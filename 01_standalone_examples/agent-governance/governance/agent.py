"""Two interchangeable "brains" for the same governed agent.

* ScriptedAgent - a fixed, deterministic plan. Needs no API key and gives the same
  result on every run, which is what you want on stage.
* ClaudeAgent - Claude plans the task itself and calls the same tools through a
  tool-use loop. Used when ANTHROPIC_API_KEY is set.

Either way, the agent acts only through GovernedTools, with the agent's own lakeFS
credentials, and finishes by opening a pull request.
"""
import json

from .tools import TOOL_SPECS

DATASET = "orders/orders.csv"

TASK = f"""You are a data-curation agent working on a lakeFS repository.

Task: prepare {DATASET} for the analytics team.
1. Remove personal data (PII) columns.
2. Remove exact duplicate rows.
3. Remove rows with an invalid country code and rows with a non-positive quantity.
4. Run validation and make sure every check passes.
5. Open a pull request into main describing what you changed and why.

Rules:
- You work only on your own branch. You cannot write to main and you cannot merge.
- Commit after each logical step, with a clear message and your reasoning: a human
  data steward will review every commit before anything reaches production.
- Only touch files under orders/.
"""


def _print_step(name, args, ok, result):
    status = "✅" if ok else "⛔"
    summary = {k: v for k, v in result.items() if k not in ("metadata", "allowed_country_codes", "columns")}
    print(f"{status} {name}({', '.join(f'{k}={v!r}' for k, v in args.items() if k not in ('description', 'reasoning'))})")
    print(f"     → {json.dumps(summary, default=str)[:300]}")


class ScriptedAgent:
    planner = "scripted"

    PLAN = [
        ("list_files", {"prefix": "orders/"}),
        ("profile_dataset", {"path": DATASET}),
        ("drop_columns", {"path": DATASET, "columns": ["customer_name", "email", "phone"],
                          "reason": "customer_name, email and phone identify people and are not needed for analytics"}),
        ("commit_changes", {"message": "Remove PII columns from orders",
                            "reasoning": "Profiling flagged customer_name, email and phone as PII. Analytics only needs "
                                         "order, product, country and amounts, so the PII columns are dropped."}),
        ("remove_duplicates", {"path": DATASET, "reason": "exact duplicate rows double-count revenue"}),
        ("commit_changes", {"message": "Remove duplicate orders",
                            "reasoning": "Profiling found exact duplicate rows. Keeping them would double-count "
                                         "revenue, so each duplicate is removed and the first copy is kept."}),
        ("remove_invalid_rows", {"path": DATASET, "rule": "invalid_country",
                                 "reason": "country must be one of the allowed ISO codes"}),
        ("remove_invalid_rows", {"path": DATASET, "rule": "non_positive_quantity",
                                 "reason": "an order must have a positive quantity"}),
        ("commit_changes", {"message": "Drop rows that fail data-quality rules",
                            "reasoning": "Rows with an unknown country code or a quantity of zero or less cannot be "
                                         "attributed or are not real orders. They are removed rather than guessed."}),
        ("run_validation", {"path": DATASET}),
        ("commit_changes", {"message": "Add validation results",
                            "reasoning": "Records the data-quality checks next to the data so the reviewer can see "
                                         "that every check passed on exactly this version."}),
    ]

    def __init__(self, tools):
        self.tools = tools

    def run(self, verbose=True):
        for name, args in self.PLAN:
            ok, result = self.tools.call(name, args)
            if verbose:
                _print_step(name, args, ok, result)
            if not ok:
                raise RuntimeError(f"step {name} failed: {result}")
        steps = [t for t in self.tools.trace if t["tool"] in ("drop_columns", "remove_duplicates", "remove_invalid_rows")]
        validation = next(t["result"] for t in reversed(self.tools.trace) if t["tool"] == "run_validation")
        lines = [f"- `{s['tool']}`: {s['result']['rows_before']} → {s['result']['rows_after']} rows "
                 f"({s['result']['reason']})" for s in steps]
        description = ("## What changed\n" + "\n".join(lines) +
                       f"\n\n## Validation\nAll checks passed: **{validation['passed']}** "
                       f"({validation['rows']} rows). Details in `orders/_quality/validation.json`.")
        args = {"title": "Curate orders dataset: remove PII, duplicates and invalid rows", "description": description}
        ok, result = self.tools.call("open_pull_request", args)
        if verbose:
            _print_step("open_pull_request", {"title": args["title"]}, ok, result)
        return result


class ClaudeAgent:
    """Claude chooses which tools to call. A manual tool-use loop keeps every call visible."""

    def __init__(self, tools, model="claude-opus-5-5", max_turns=25):
        import anthropic  # imported here so scripted mode works without the package configured
        self.client = anthropic.Anthropic()
        self.model = model
        self.max_turns = max_turns
        self.tools = tools
        self.planner = model

    def run(self, verbose=True):
        tools = [{**t, "strict": True} for t in TOOL_SPECS]
        messages = [{"role": "user", "content": TASK + "\nStart by looking at the data."}]
        for _ in range(self.max_turns):
            response = self.client.beta.messages.create(
                model=self.model,
                max_tokens=16000,
                thinking={"type": "adaptive"},
                output_config={"effort": "medium"},
                # If Claude declines a request, the API retries it on a fallback model.
                betas=["server-side-fallback-2026-07-01"],
                fallbacks="default",
                tools=tools,
                messages=messages,
            )
            messages.append({"role": "assistant", "content": response.content})
            for block in response.content:
                if block.type == "text" and block.text.strip() and verbose:
                    print(f"🤖 {block.text.strip()}\n")
            if response.stop_reason == "pause_turn":
                continue
            if response.stop_reason != "tool_use":
                if response.stop_reason in ("refusal", "max_tokens"):
                    raise RuntimeError(f"Claude stopped early: {response.stop_reason}")
                break
            results = []
            for block in response.content:
                if block.type != "tool_use":
                    continue
                ok, result = self.tools.call(block.name, dict(block.input))
                if verbose:
                    _print_step(block.name, dict(block.input), ok, result)
                results.append({"type": "tool_result", "tool_use_id": block.id,
                                "content": json.dumps(result, default=str), "is_error": not ok})
            messages.append({"role": "user", "content": results})
        if not self.tools.pull_request_id:
            raise RuntimeError("Claude finished without opening a pull request - re-run, or use the scripted agent")
        return {"pull_request_id": self.tools.pull_request_id}
