"""Black-box process checks for the bounded synthetic-only F# comparator."""
import copy
import json
from pathlib import Path
import subprocess
import sys


def run(document, status, line, *, raw=False, argv=()):
    payload = document if raw else json.dumps(document).encode("utf-8")
    result = subprocess.run(["dotnet", str(DLL), *argv], input=payload,
                            capture_output=True, timeout=12, check=False)
    assert result.returncode == status, (status, result.returncode, result.stderr[:200])
    expected = (line + "\n").encode()
    if status == 2:
        assert result.stdout == b"" and result.stderr == expected, result
    else:
        assert result.stdout == expected and result.stderr == b"", result


def projection(commands):
    return {"version": 1, "commands": commands,
            "records": [{**command, "sequence": i * 3 + 1}
                        for i, command in enumerate(commands)]}


def main():
    commands = [
        {"kind": "activity", "input": 7, "timeoutTicks": 1234, "header": True},
        {"kind": "timer", "durationTicks": 11, "fireAtTicks": 22},
        {"kind": "timerCancel"},
        {"kind": "complete", "result": 42},
        {"kind": "failed", "nonRetryable": False},
        {"kind": "cancelled", "alternate": False},
    ]
    good = projection(commands)
    run(good, 0, "MATCHED 6")
    run(projection([]), 0, "MATCHED 0")
    changes = [
        (0, "input", 8, "ActivityInput"),
        (0, "timeoutTicks", 1235, "ActivityOptions"),
        (0, "header", False, "ActivityHeaders"),
        (1, "durationTicks", 12, "TimerDuration"),
        (1, "fireAtTicks", 23, "TimerFireAt"),
        (3, "result", 43, "WorkflowResult"),
        (4, "nonRetryable", True, "WorkflowFailure"),
        (5, "alternate", True, "CancelReason"),
    ]
    for index, name, value, field in changes:
        bad = copy.deepcopy(good)
        bad["records"][index][name] = value
        run(bad, 3, f"DIVERGENCE row={index + 1} field={field}")
    bad = copy.deepcopy(good)
    bad["records"][1]["sequence"] = 1
    run(bad, 3, "DIVERGENCE row=2 field=Sequence")
    bad = copy.deepcopy(good)
    bad["records"][2]["sequence"] = 2
    run(bad, 3, "DIVERGENCE row=3 field=Sequence")
    bad = copy.deepcopy(good)
    bad["records"].pop()
    run(bad, 3, "DIVERGENCE row=6 field=MissingRecord")
    bad = copy.deepcopy(good)
    bad["commands"].pop()
    run(bad, 3, "DIVERGENCE row=6 field=MissingCommand")
    bad = copy.deepcopy(good)
    bad["records"][0] = {"kind": "timerCancel", "sequence": 1}
    run(bad, 3, "DIVERGENCE row=1 field=Variant")
    bad = copy.deepcopy(good)
    bad["records"][0]["input"] = 9
    bad["records"][3]["result"] = 99
    run(bad, 3, "DIVERGENCE row=1 field=ActivityInput")
    long = projection([{"kind": "timerCancel"}] * 4096)
    run(long, 0, "MATCHED 4096")
    long["records"][2047] = {"kind": "complete", "result": 2, "sequence": 6142}
    run(long, 3, "DIVERGENCE row=2048 field=Variant")

    malformed = [
        {"version": 2, "commands": [], "records": []},
        {"version": True, "commands": [], "records": []},
        {"version": 1, "commands": {}, "records": []},
        {"version": 1, "commands": [{"kind": "unknown"}], "records": []},
        {"version": 1, "commands": [{"kind": "complete", "result": -1}], "records": []},
        {"version": 1, "commands": [{"kind": "complete", "result": 256}], "records": []},
        {"version": 1, "commands": [{"kind": "complete", "result": 1.5}], "records": []},
        {"version": 1, "commands": [{"kind": "activity", "input": 1, "timeoutTicks": 2, "header": 0}], "records": []},
        {"version": 1, "commands": [{"kind": "timer", "durationTicks": -1, "fireAtTicks": 0}], "records": []},
        {"version": 1, "commands": [{"kind": "timerCancel", "extra": "not echoed"}], "records": []},
        {"version": 1, "commands": [{"kind": "complete"}], "records": []},
        {"version": 1, "commands": [], "records": [{"kind": "timerCancel", "sequence": 0}]},
        {"version": 1, "commands": [], "records": [{"kind": "timerCancel"}]},
        {"version": 1, "commands": [], "records": [], "secret": "not echoed"},
        projection([{"kind": "timerCancel"}] * 4097),
    ]
    for document in malformed:
        run(document, 2, "INVALID_FIXTURE")
    for raw in [b"{}", b"null", b"{", b'{"version":1,"version":1,"commands":[],"records":[]}',
                b'{"version":1,"commands":[{"kind":"timerCancel","kind":"timerCancel"}],"records":[]}',
                b" " * (512 * 1024 + 1), b"\xff"]:
        run(raw, 2, "INVALID_FIXTURE", raw=True)
    run(good, 2, "INVALID_FIXTURE", argv=("not-a-file",))
    print("Standalone replay: 4096 rows, 8 field mutations, first divergence, sequence, malformed and bound controls passed.")


if __name__ == "__main__":
    DLL = Path(sys.argv[1]).resolve()
    main()
