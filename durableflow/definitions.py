from graphlib import TopologicalSorter

# Each entry lists the direct parents whose outputs the task consumes.
WORKFLOWS = {
    "extract_skills": {"extract_skills": ()},
    "candidate_report": {
        "read_candidate": (),
        "extract_skills": ("read_candidate",),
        "save_report": ("extract_skills",),
    },
    "candidate_summary": {
        "read_candidate": (),
        "extract_skills": ("read_candidate",),
        "count_words": ("read_candidate",),
        "save_report": ("extract_skills", "count_words"),
    },
}


def execution_order(graph: dict[str, tuple[str, ...]]) -> list[str]:
    for parents in graph.values():
        for parent in parents:
            if parent not in graph:
                raise ValueError(f"Unknown dependency: {parent}")
    # static_order raises CycleError (a ValueError) before we insert any rows.
    return list(TopologicalSorter(graph).static_order())
