
from .doctor import Diagnosis


def to_markdown(diags: list[Diagnosis], title: str | None = None) -> str:
    if not diags:
        return "No failed tasks in this run."
    out = [f"# Incident report: {title or diags[0].run_id}", ""]
    for d in diags:
        out += [
            f"## {d.summary}",
            f"**Task:** `{d.task_id}` | **Type:** {d.category} | **Confidence:** {d.confidence}",
            "",
            f"**Root cause:** {d.root_cause}",
            "",
            "**Evidence**",
            *[f"- {e}" for e in d.evidence],
        ]
        if d.affected_models or d.affected_exposures:
            out += ["", "**Impact**"]
            if d.affected_models:
                out.append(f"- Models: {', '.join(d.affected_models)}")
            if d.affected_exposures:
                out.append(f"- Dashboards / consumers: {', '.join(d.affected_exposures)}")
        out += ["", "**Fix**", *[f"{i}. {f}" for i, f in enumerate(d.fix, 1)], ""]
    return "\n".join(out).rstrip() + "\n"
