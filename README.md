# Boodskap SDK for Python

Send values to your Space. Python 3.9 or newer, sync and asyncio, no dependencies.

```
pip install boodskap
```

```python
import boodskap

thing = boodskap.connect("YOUR_SPACE_ADDRESS", "YOUR_THING_TOKEN")
thing.send({"temperature": 21.5})
```

Both values are on your Thing's page, under "Show the code". Every name you send becomes a Signal with its
own live block; there is nothing to set up first.

## What `send` does for you

- **Keeps a queue.** `send` returns at once. If the network is away, messages wait (1,000 by default) and
  go out in order when it is back. A program that ends right after `send` still delivers what it queued.
- **Tries again**, waiting a little longer each time, when the network or the server has a bad moment.
- **Stops at a limit.** When your plan's limit is reached it does not keep trying, and says which limit:

```python
try:
    thing.send({"temperature": 21.5}).result()   # .result() waits for the answer
except boodskap.QuotaError as error:
    print("Limit reached:", error.meter, error.used, "of", error.limit)
```

`thing.flush()` waits until everything queued is delivered; `thing.pending` says how many wait.
`boodskap.connect(address, token, on_problem=print)` is told about every message that could not be delivered.

## Doing what your Space asks

A button, switch or slider on a Board sends your Thing a command: a name, and sometimes a value.

```python
def do(command):
    if command.name == "pump":
        set_pump(command.value)

thing.on_command(do)
```

When your function returns, the Space is told it was done, and the Board says "Done". If it raises, the
Space is not told, and `on_problem` hears why. A command sent while your Thing was away arrives when it is
back, for an hour. A plain press has no value: `command.value` is `None`. The library holds a connection
open in the background (a WebSocket, from the standard library alone), so a command arrives the moment it
is sent. While that connection is away it asks every two seconds instead;
`thing.on_command(do, every=0.5)` asks more often, and `hold=False` only asks.
`thing.on_command(do).stop()` stops listening, and so does `thing.close()`: when `stop()` returns, every
command the library took has been run. It needs the Thing's own token.

## asyncio

```python
import boodskap.aio

thing = boodskap.aio.connect("YOUR_SPACE_ADDRESS", "YOUR_THING_TOKEN")
await thing.send({"temperature": 21.5})
```

`thing.on_command(do)` works the same here, and `do` may be an `async def`; `await listening.stop()`.

Apache-2.0.
