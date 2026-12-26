#pragma once
#include <atomic>
#include <future>
#include <map>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <thread>
#include <vector>

struct Job {
    std::string id;
    std::string command;
    std::vector<std::string> dependencies;
    std::optional<std::string> semaphore;
};
struct Graph {
    unsigned max_parallel = 4;
    std::map<std::string, unsigned> semaphores;
    std::map<std::string, Job> jobs;
};
Graph load_config(const std::string& path);
void validate_graph(const Graph& graph);
class Scheduler {
public:
    Scheduler(Graph graph, unsigned limit);
    bool run();
private:
    Graph graph_;
    unsigned limit_;
};
