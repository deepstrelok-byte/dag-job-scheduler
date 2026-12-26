#include "scheduler.hpp"
#include <chrono>
#include <cerrno>
#include <csignal>
#include <cstring>
#include <iostream>
#include <memory>
#include <semaphore.h>
#include <stdexcept>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

namespace {
std::mutex pid_mutex;
std::map<std::string, pid_t> running_pids;
std::atomic<bool> cancelled{false};

int execute_command(const Job& job) {
    if (cancelled.load()) return 125;
    const pid_t pid = fork();
    if (pid < 0) { std::cerr << "[" << job.id << "] fork failed: " << std::strerror(errno) << "\n"; return 126; }
    if (pid == 0) {
        setpgid(0, 0);
        execl("/bin/bash", "bash", "-c", job.command.c_str(), static_cast<char*>(nullptr));
        _exit(127);
    }
    setpgid(pid, pid);
    { std::lock_guard lock(pid_mutex); running_pids[job.id] = pid; }
    int status = 0;
    for (;;) {
        const pid_t waited = waitpid(pid, &status, WNOHANG);
        if (waited == pid) break;
        if (waited < 0 && errno != EINTR) { status = 0; break; }
        if (cancelled.load()) kill(-pid, SIGTERM);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    { std::lock_guard lock(pid_mutex); running_pids.erase(job.id); }
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    if (WIFSIGNALED(status)) return 128 + WTERMSIG(status);
    return 127;
}
void stop_all() {
    cancelled.store(true);
    std::lock_guard lock(pid_mutex);
    for (const auto& [id, pid] : running_pids) { (void)id; kill(-pid, SIGTERM); }
}
}

Scheduler::Scheduler(Graph graph, unsigned limit) : graph_(std::move(graph)), limit_(limit) {}

bool Scheduler::run() {
    enum class State { Waiting, Running, Done, Failed };
    std::map<std::string, State> state;
    struct SemaphoreSet {
        std::map<std::string, std::unique_ptr<sem_t>> values;
        SemaphoreSet(const std::map<std::string, unsigned>& capacities) {
            for (const auto& [name, capacity] : capacities) {
                auto semaphore = std::make_unique<sem_t>();
                if (sem_init(semaphore.get(), 0, capacity) != 0) {
                    for (auto& [initialized_name, initialized] : values) {
                        (void)initialized_name;
                        sem_destroy(initialized.get());
                    }
                    throw std::runtime_error("sem_init failed for semaphore '" + name + "'");
                }
                values.emplace(name, std::move(semaphore));
            }
        }
        ~SemaphoreSet() {
            for (auto& [name, semaphore] : values) {
                (void)name;
                sem_destroy(semaphore.get());
            }
        }
        bool try_acquire(const std::string& name) {
            int result;
            do { result = sem_trywait(values.at(name).get()); }
            while (result == -1 && errno == EINTR);
            return result == 0;
        }
        void release(const std::string& name) {
            sem_post(values.at(name).get());
        }
    } semaphores(graph_.semaphores);

    for (const auto& [id, job] : graph_.jobs) { (void)job; state[id] = State::Waiting; }
    struct Active { std::future<int> result; std::optional<std::string> semaphore; };
    std::map<std::string, Active> active;
    std::size_t completed = 0;
    bool failed = false;
    std::cout << "Scheduler started\n";

    while (completed < graph_.jobs.size() && !failed) {
        bool launched = false;
        for (const auto& [id, job] : graph_.jobs) {
            if (active.size() >= limit_) break;
            if (state[id] != State::Waiting) continue;
            bool ready = true;
            for (const auto& dep : job.dependencies) if (state[dep] != State::Done) { ready = false; break; }
            if (!ready) continue;
            if (job.semaphore && !semaphores.try_acquire(*job.semaphore)) continue;
            state[id] = State::Running;
            std::cout << "[START] " << id << "\n";
            try {
                active.emplace(id, Active{std::async(std::launch::async, [job] { return execute_command(job); }), job.semaphore});
                launched = true;
            } catch (...) {
                if (job.semaphore) semaphores.release(*job.semaphore);
                state[id] = State::Waiting;
                throw;
            }
        }
        for (auto it = active.begin(); it != active.end();) {
            if (it->second.result.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
                const int code = it->second.result.get();
                const auto id = it->first;
                if (it->second.semaphore) semaphores.release(*it->second.semaphore);
                if (code == 0) { state[id] = State::Done; ++completed; std::cout << "[DONE]  " << id << "\n"; }
                else { state[id] = State::Failed; std::cerr << "[FAIL]  " << id << " (exit code " << code << ")\n"; failed = true; }
                it = active.erase(it);
            } else ++it;
        }
        if (failed) break;
        if (!launched && active.empty() && completed < graph_.jobs.size()) {
            // A job may have become ready in this iteration when a future
            // completed. Check readiness before declaring a deadlock; it will
            // be launched at the beginning of the next scheduler iteration.
            bool ready_waiting_job = false;
            for (const auto& [id, job] : graph_.jobs) {
                if (state[id] != State::Waiting) continue;
                bool dependencies_done = true;
                for (const auto& dep : job.dependencies) {
                    if (state[dep] != State::Done) { dependencies_done = false; break; }
                }
                if (dependencies_done) {
                    ready_waiting_job = true;
                    break;
                }
            }
            if (!ready_waiting_job) {
                std::cerr << "Scheduler deadlock: no runnable jobs\n";
                failed = true;
                break;
            }
        }
        if (!launched) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    if (failed) {
        stop_all();
        for (auto& [id, task] : active) { (void)id; task.result.wait(); }
        std::cerr << "DAG execution aborted\n";
        return false;
    }
    std::cout << "All jobs completed successfully\n";
    return true;
}
