import re

SKILLS = ("Python", "FastAPI", "PostgreSQL", "SQL", "Docker", "Redis")


def extract_skills(text: str) -> list[str]:
    words = set(re.findall(r"\w+", text.casefold()))
    return [skill for skill in SKILLS if skill.casefold() in words]
