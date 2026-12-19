"""Import in the authorized Maya process. Only ask() reads current selection."""
import os
import time
from client import turn


def ask(question=None):
    from maya import cmds
    scene = cmds.file(query=True, sceneName=True, shortName=True)
    if not scene:
        raise ValueError("Save the scene first")
    snapshot = dict(instance=os.environ["DCC_INSTANCE_ID"], pid=os.getpid(),
                    scene=scene, selection=cmds.ls(selection=True, long=True) or [],
                    captured_at_ms=time.time_ns() // 1_000_000)
    if question:
        return turn("chat", text=question, snapshot=snapshot)["result"]["text"]
    return turn("scene", snapshot=snapshot)["result"]


if __name__ == "__main__":
    print(turn("status")["result"])
