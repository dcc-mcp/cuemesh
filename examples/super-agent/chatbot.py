"""Run with Python 3. Type /quit to exit."""
from client import events, turn


def ask(line):
    cmd, _, arg = line.partition(" ")
    if cmd == "/remember":
        return turn("remember", text=arg)
    if cmd == "/recall":
        return turn("recall", query=arg)
    if cmd == "/forget":
        return turn("forget", source=arg)
    if cmd == "/with":
        source, _, text = arg.partition(" ")
        return turn("chat", text=text, memory={"source": source})
    return turn("chat", text=line)


if __name__ == "__main__":
    cursor = -1
    while True:
        line = input("> ").strip()
        if line == "/quit":
            break
        if line == "/events":
            page = events(cursor)
            print(page)
            cursor = page["cursor"]
        elif line:
            print(ask(line)["result"])
