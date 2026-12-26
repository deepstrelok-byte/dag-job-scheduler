#include "scheduler.hpp"
#include <yaml-cpp/yaml.h>
#include <set>
#include <stdexcept>

Graph load_config(const std::string& path) {
    const auto root = YAML::LoadFile(path);
    Graph graph;
    graph.max_parallel = root["max_parallel"] ? root["max_parallel"].as<unsigned>() : 4U;
    if (!root["jobs"] || !root["jobs"].IsSequence())
        throw std::runtime_error("Configuration must contain a 'jobs' sequence");
    if (root["semaphores"]) {
        for (const auto& item : root["semaphores"]) {
            const auto name = item.first.as<std::string>();
            const auto capacity = item.second.as<unsigned>();
            if (name.empty() || capacity == 0) throw std::runtime_error("Semaphore name and capacity must be valid");
            if (!graph.semaphores.emplace(name, capacity).second) throw std::runtime_error("Duplicate semaphore: " + name);
        }
    }
    for (const auto& node : root["jobs"]) {
        Job job;
        job.id = node["id"].as<std::string>();
        job.command = node["command"].as<std::string>();
        if (node["depends_on"])
            for (const auto& dep : node["depends_on"]) job.dependencies.push_back(dep.as<std::string>());
        if (node["semaphore"]) job.semaphore = node["semaphore"].as<std::string>();
        if (job.id.empty() || job.command.empty()) throw std::runtime_error("Every job needs a non-empty id and command");
        if (!graph.jobs.emplace(job.id, std::move(job)).second) throw std::runtime_error("Duplicate job id");
    }
    return graph;
}

void validate_graph(const Graph& graph) {
    if (graph.jobs.empty()) throw std::runtime_error("DAG must contain at least one job");
    std::map<std::string, unsigned> indegree;
    std::map<std::string, std::vector<std::string>> outgoing;
    for (const auto& [id, job] : graph.jobs) indegree[id] = 0;
    for (const auto& [id, job] : graph.jobs) {
        if (job.semaphore && !graph.semaphores.contains(*job.semaphore))
            throw std::runtime_error("Job '" + id + "' refers to undefined semaphore '" + *job.semaphore + "'");
        std::set<std::string> unique;
        for (const auto& dep : job.dependencies) {
            if (!graph.jobs.contains(dep)) throw std::runtime_error("Unknown dependency '" + dep + "' in job '" + id + "'");
            if (dep == id) throw std::runtime_error("Job cannot depend on itself: " + id);
            if (!unique.insert(dep).second) throw std::runtime_error("Duplicate dependency in job: " + id);
            ++indegree[id]; outgoing[dep].push_back(id);
        }
    }
    std::queue<std::string> q;
    for (const auto& [id, degree] : indegree) if (degree == 0) q.push(id);
    const auto start_count = q.size();
    if (start_count == 0) throw std::runtime_error("DAG has no starting jobs (cycle detected)");
    std::size_t visited = 0;
    while (!q.empty()) {
        auto id = q.front(); q.pop(); ++visited;
        for (const auto& next : outgoing[id]) if (--indegree[next] == 0) q.push(next);
    }
    if (visited != graph.jobs.size()) throw std::runtime_error("Cycle detected in job graph");
    std::size_t end_count = 0;
    for (const auto& [id, job] : graph.jobs) if (outgoing[id].empty()) ++end_count;
    if (end_count == 0) throw std::runtime_error("DAG has no finishing jobs");

    // Connectivity is checked in the undirected version of the graph.
    std::map<std::string, std::vector<std::string>> adjacent;
    for (const auto& [id, job] : graph.jobs) for (const auto& dep : job.dependencies) {
        adjacent[id].push_back(dep); adjacent[dep].push_back(id);
    }
    std::set<std::string> seen;
    std::queue<std::string> walk; walk.push(graph.jobs.begin()->first); seen.insert(graph.jobs.begin()->first);
    while (!walk.empty()) { auto id=walk.front(); walk.pop(); for (const auto& n: adjacent[id]) if(seen.insert(n).second) walk.push(n); }
    if (seen.size() != graph.jobs.size()) throw std::runtime_error("Graph contains more than one connected component");
}
