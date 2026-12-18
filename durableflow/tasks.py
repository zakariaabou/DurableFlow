import re
from threading import Event

SKILLS = ("Python", "FastAPI", "PostgreSQL", "SQL", "Docker", "Redis")


def extract_skills(text: str) -> list[str]:
    words = set(re.findall(r"\w+", text.casefold()))
    return [skill for skill in SKILLS if skill.casefold() in words]


def execute_task(name: str, inputs: dict, stopped: Event | None = None):
    # Long-running handlers can repeat this check between units of work.
    if stopped is not None and stopped.is_set():
        return None
    if name == "read_candidate":
        return inputs["text"]
    if name == "extract_skills":
        # Standalone requests supply text directly. Chained requests use the parent output.
        source = inputs["read_candidate"] if "read_candidate" in inputs else inputs["text"]
        return extract_skills(source)
    if name == "count_words":
        return len(inputs["read_candidate"].split())
    if name == "save_report":
        report = {"skills": inputs["extract_skills"]}
        if "count_words" in inputs:
            report["word_count"] = inputs["count_words"]
        return report
    raise ValueError(f"Unknown task: {name}")
