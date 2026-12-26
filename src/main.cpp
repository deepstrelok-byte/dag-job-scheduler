#include "scheduler.hpp"
#include <iostream>

int main(int argc, char** argv) {
    if (argc < 2 || argc > 3) {
        std::cerr << "Usage: dag_scheduler <config.yaml> [max_parallel_jobs]\n";
        return 2;
    }
    try {
        auto graph = load_config(argv[1]);
        const unsigned limit = argc == 3 ? static_cast<unsigned>(std::stoul(argv[2])) : graph.max_parallel;
        if (limit == 0) throw std::runtime_error("Maximum parallel jobs must be greater than zero");
        validate_graph(graph);
        std::cout << "Configuration is valid. Jobs: " << graph.jobs.size()
                  << ", max parallel: " << limit << "\n";
        Scheduler scheduler(std::move(graph), limit);
        return scheduler.run() ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << "\n";
        return 2;
    }
}
