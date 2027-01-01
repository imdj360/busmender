# BusMender

BusMender is a test of [Blood](https://blood-lang.org), a pre-alpha programming language: what is it like to build a real desktop app in it? The result is an Azure Service Bus explorer with a native Mac app, a command line, and an MCP server for AI assistants.

![BusMender showing a dead-lettered order and the reason it failed](docs/screenshot.png)

It shows the messages in your queues, topics and subscriptions, tells you why some failed, and sends them again. It draws its own window with Blood's `ui` package and speaks AMQP through a small C layer over [Qpid Proton](https://qpid.apache.org/proton/).

If you are here for the language, read [what Blood made easier](#what-blood-made-easier) and [what it made harder](#what-blood-made-harder).

If you need a Service Bus tool for daily work, good ones already exist: [Service Bus Explorer](https://github.com/paolosalvatori/ServiceBusExplorer), the established choice on Windows, and [Dispatched](https://github.com/Horizon-Tech-doo/dispatched), which runs on macOS, Windows and Linux. Dispatched is a public preview, and its authors say it is not ready for production use yet. [How it compares](#how-it-compares) shows what each of them can do.

**New here?** [Using BusMender](docs/guide.md) starts with a five-minute tour on sample data.

## Download

With [Homebrew](https://brew.sh), on a Mac or on Linux:

```sh
brew tap imdj360/busmender https://github.com/imdj360/busmender
brew install imdj360/busmender/busmender
```

That installs the `busmender` command line, and on a Mac also the window. Open it with `open "$(brew --prefix)/opt/busmender/BusMender.app"`.

On Linux you need Debian 12, Ubuntu 24.04, Fedora 41, openSUSE Leap 15.6 or newer, also with Homebrew.

Both this and the files below are version 0.9.0.

Or get version 0.9.0 from the [release page](https://github.com/imdj360/busmender/releases/tag/v0.9.0), which also lists the checksums:

- **Mac** (Apple Silicon, macOS 15 or later): [BusMender-0.9.0-macos-arm64.zip](https://github.com/imdj360/busmender/releases/download/v0.9.0/BusMender-0.9.0-macos-arm64.zip), about 8 MB. Unzip it and move BusMender to Applications. The command line is inside, at `BusMender.app/Contents/MacOS/busmender`.
- **Linux** (Debian 12, Ubuntu 24.04, Fedora 41, openSUSE Leap 15.6 or newer): the `busmender` command line for [Intel and AMD](https://github.com/imdj360/busmender/releases/download/v0.9.0/busmender-0.9.0-linux-amd64.tar.gz) or [ARM](https://github.com/imdj360/busmender/releases/download/v0.9.0/busmender-0.9.0-linux-arm64.tar.gz). Unpack it and run `./busmender/busmender list --demo`. It needs the `ca-certificates` package to connect to Azure. There is no window yet, and connections cannot be saved.
- **Windows** 11, as an experiment: [BusMender for Intel and AMD](https://github.com/imdj360/busmender/releases/download/v0.9.0/busmender-0.9.0-windows-x64.zip), with the window and the command line. Unzip it and open `BusMenderApp.exe`. It also runs on ARM, where you can get [only the command line](https://github.com/imdj360/busmender/releases/download/v0.9.0/busmender-0.9.0-windows-arm64.zip) made for it. [Using it on Windows](docs/guide.md#on-windows) tells the rest.

The scripts in [packaging](packaging) build these files.

The Mac app is not signed with an Apple Developer account, so macOS blocks it the first time you open it. If you trust the source of your copy, open System Settings, go to Privacy & Security, scroll down and choose "Open Anyway" next to BusMender.

## Build it

You need an Apple Silicon Mac with Apple Clang 17 or newer (`clang --version`), Blood v0.0.30 and Qpid Proton:

```sh
curl -fsSL https://blood-lang.org/install.sh | sh -s -- --version 0.0.30
export PATH="$HOME/.blood/bin:$PATH"
brew install qpid-proton

git clone https://github.com/imdj360/busmender.git
cd busmender

blood build sb_app.main -o ./target/busmender-app
./target/busmender-app
```

That starts in demo mode, with sample messages and no network. To connect to something real:

```sh
# Microsoft's local emulator
docker compose -f emulator/docker-compose.yml up -d
./target/busmender-app --emulator

# An Azure namespace, or a single entity when the string has an EntityPath
export BUSMENDER_CONNECTION_STRING="Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=..."
./target/busmender-app
```

To sign in with your Azure account instead of a key, use the address of the namespace. BusMender asks the [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli) for a token, so sign in with that first:

```sh
az login
export BUSMENDER_CONNECTION_STRING="<namespace>.servicebus.windows.net"
./target/busmender-app
```

If Microsoft says that your account does not exist in the tenant, use `az login --tenant <your tenant ID>`.

Your account needs the role "Azure Service Bus Data Owner" to list a namespace; being Owner of the subscription is not enough. With a smaller role, such as "Azure Service Bus Data Receiver", open one entity: `<namespace>.servicebus.windows.net/orders`. Tokens stay in memory, and saving the connection stores only the address.

You can also paste a connection string or an address into the Connect dialog. Give it a name there to save it in the macOS Keychain and open it later with one click. Or pass it with `--connection-string`. Other users of the same computer can see command-line arguments, so prefer the variable.

Azure connections start read-only. Add `--read-only` to start the emulator that way too.

### Build it on Windows

Blood's support for Windows is experimental, and so is this. You need:

- [Blood for Windows](https://github.com/anomalyco/blood/blob/dev/docs/windows-bootstrap.md), version 0.0.30
- Visual Studio 2022 or its Build Tools, with the C++ tools, Clang, CMake and a Windows SDK
- Python 3.9 or later, only to build Proton

```powershell
git clone https://github.com/imdj360/busmender.git
cd busmender
powershell -ExecutionPolicy Bypass -File packaging\windows\build.ps1 -Arch x64    # or arm64
```

The script downloads and builds Proton, then writes a zip file to `target\packaging`. For x64 it has the window, `BusMenderApp.exe`, and the command line, `busmender.exe`. Blood cannot build the window for ARM yet.

### From the command line

`busmender` works without opening a window. The commands that read cannot change anything: the compiler checks that.

```sh
blood build sb_cli.main -o ./target/busmender

./target/busmender list --demo                       # sample data, no network
./target/busmender reasons orders --demo             # dead letters, counted by reason
./target/busmender peek orders --dlq --max 10        # uses BUSMENDER_CONNECTION_STRING
./target/busmender peek orders --saved prod --json   # a saved connection, whole messages as JSON
./target/busmender peek orders --dlq --max 5000 --filter 'tenant=acme total>100'
./target/busmender trace corr-checkout-88a1 --demo   # one correlation ID, in every queue and subscription
```

Save a connection to use it by name. The connection string comes from standard input, as other users of the computer can see arguments. The Mac keeps it in the Keychain, and Windows in the Credential Manager:

```sh
pbpaste | ./target/busmender save prod            # the one you copied; Get-Clipboard on Windows
./target/busmender list --saved prod
./target/busmender forget prod --yes
```

It can also replay, purge, send, and manage settings, filters and policies. Whatever removes something only tells what it would do, until you add `--yes`:

```sh
./target/busmender replay orders --reason BadJson          # says how many, and changes nothing
./target/busmender replay orders --reason BadJson --yes    # or --seq 12,15, or --all
./target/busmender replay orders --reason BadJson --first 5 --yes    # try five before the rest
./target/busmender replay orders --reason BadTenant --property tenant=acme --yes    # repair a property on every copy
./target/busmender replay orders --reason BadStatus --body-field status=New --yes    # or a field in every JSON body
./target/busmender move orders --dlq --to parking --yes          # all dead letters; without --dlq the active messages
./target/busmender import orders --file failed.json --yes         # sends the messages of an exported file
./target/busmender copy orders --dlq --seq 12,15 --to orders --to-saved shop-test --yes    # to another namespace
./target/busmender overview --html > overview.html       # the whole namespace as a web page; --json for scripts
./target/busmender export-emulator > Config.json          # the same queues for Microsoft's local emulator
./target/busmender check                                 # mistakes in the setup; ends with 0, 1 for problems, or 2
./target/busmender compare --to-saved shop-test    # what differs; ends with 0, 1 for differences, or 2 when it could not read everything
./target/busmender purge orders --yes                      # permanently deletes every dead letter
./target/busmender purge orders --active --yes             # permanently deletes the messages that are waiting
./target/busmender purge orders --seq 12,15 --yes          # only these two dead letters
echo '{"id": 1}' | ./target/busmender send orders --body -
./target/busmender send orders --body hi --property tenant=acme --property amount:number=500

./target/busmender send orders --body hi --at 2h           # deliver it later; prints its number
./target/busmender cancel orders --seq 1001 --yes          # cancel it before then
./target/busmender cancel orders --all --yes               # cancel everything scheduled on this queue
./target/busmender send orders --template "New order"      # a template that the app saved

./target/busmender filters events/Subscriptions/billing
./target/busmender add-filter events/Subscriptions/billing --name big --sql "amount > 100"
./target/busmender delete-filter events/Subscriptions/billing --name '$Default' --yes
./target/busmender try-filter events/Subscriptions/billing --sql "amount > 100"    # which messages would match

./target/busmender change-settings orders --status paused --yes          # or active, no-sending, no-receiving
./target/busmender change-settings orders --forward-to archive --yes     # or none
./target/busmender create orders-2 --like orders           # another queue with the same settings
./target/busmender create invoices --sessions --lock 2m --expire 14d    # a queue from scratch
./target/busmender create events --topic                   # or a topic; events/Subscriptions/audit is a subscription
./target/busmender delete old-queue                        # says what is in it, and changes nothing

./target/busmender sessions payments                       # which sessions have messages
./target/busmender policies orders                         # names and rights, never a key
./target/busmender log --max 20                            # what BusMender changed
```

Like the app, `replay` gives copies a new message ID when the target may discard repeated ones, and it reaches the first 4,000 dead letters. When something was skipped or stopped early, `busmender` says why and exits with status 1.

Results go to standard output and everything else to standard error, so the JSON can be piped into other tools. `busmender help` lists all options. macOS asks for your permission when `busmender` reads a connection that the app saved, or the other way round, and `busmender` waits for your answer. Choose "Always Allow" to be asked only once per build.

### From an AI assistant

`busmender mcp` is a [Model Context Protocol](https://modelcontextprotocol.io) server with nine read-only tools. An assistant can list entities, peek at messages, count dead letters by reason, and trace a correlation ID through every queue. To find out why a message did not arrive, it can also check the whole namespace for mistakes, read the settings of an entity and the filters of a subscription, try a filter on the messages that are there, and list sessions. For example, in Claude Code:

```sh
claude mcp add busmender -- "$PWD/target/busmender" mcp --saved prod
```

You choose the namespace when you add the server, and the assistant cannot switch to another one. It never sees the connection string. Run `./target/busmender list --saved prod` once before that and choose "Always Allow", or the server waits for your permission when the assistant starts it.

You decide what else it may do:

| Option after `mcp` | The assistant can also |
|---|---|
| `--allow-changes` | replay dead letters, send messages now or later, and move messages to another queue |
| `--allow-deletes` | do all that, delete up to 50 chosen messages at a time, and cancel scheduled ones |

Replaying, moving, deleting and cancelling first tell what they would do, and the assistant is asked to show you that before it confirms. That is a request to the assistant, not a lock, so keep your client's own approval for these tools switched on. There is no tool to empty or delete a queue, to change settings or filters, or to see a key. Every change is in the log.

**The assistant, and the company that runs it, will see the messages it reads.** Leave this off for namespaces with personal or confidential data. Messages can also contain text written to mislead an assistant. The server cannot change anything unless you allow it, but other tools you gave the assistant might.

## What it does

- **Browse** queues, topics and subscriptions, with message counts from Azure.
- **Open several namespaces** side by side in one list, and search them all at once. Each has its own Read-Only lock, and dialogs that change something name the namespace. A replay or purge goes on in its own namespace while you look at another.
- **Pin** the queues, topics and subscriptions you work with, so that they stay at the top of the list.
- **Peek** at active and dead-lettered messages without locking them, 50 at a time, and search them for text or for conditions such as `tenant=acme total>100`, on fields, properties and the JSON body.
- **MassTransit, NServiceBus and CloudEvents**: the message type, who sent it, the queue where it failed, and the exception with its stack trace are shown in a clear block, for waiting and failed messages. Also in the JSON of the command line and MCP.
- **Read compressed bodies**: gzip, zlib and deflate are shown unpacked, up to 1 MB. Replay and export keep the original bytes.
- **Trace** a correlation ID or message ID through all queues and subscriptions of a namespace, waiting and failed, oldest first. It searches the first 500 messages of each list, says where there are more, and can search further. Messages that a receiver finished are gone, so it cannot show those.
- **Watch** a queue: new messages appear within seconds, without locking any.
- **Compare** two messages side by side, field by field and line by line.
- **Compare two namespaces**, such as test and production: queues, topics and subscriptions that only one has, and settings and filters that differ. It only reads, and says what it could not read instead of calling it missing. Save the result as a web page to send or print.
- **Overview** of a whole namespace as a web page: every queue, topic and subscription with its settings, filters and forwards, with a drawing of where messages go. No messages and no keys.
- **Export for Microsoft's emulator**: a `Config.json` with the same queues, topics, subscriptions, filters and forwards as the real namespace, and a list of what differs there.
- **Check** a namespace for mistakes: forwards to a missing or paused queue, circles, more than 4 forwards in a row, filters without effect, and topics that nobody listens to. In the overview, on the command line, and for AI assistants.
- **Light or dark**, with columns that you can drag wider. The app remembers both, and opens the namespaces of last time again, read-only. `~/Library/Application Support/BusMender/settings.json` holds their names, addresses and what you pinned, never a key.
- **Copy** a message ID, error, body or property with one click.
- **Use the keyboard**: ↑ and ↓ move through the messages, ⌘F searches them, ⌘R refreshes, and Escape closes a dialog.
- **Group** dead letters by reason, most common first. Click a reason to hide or show its messages. The counts cover the messages that are loaded, not the whole queue.
- **Export** one message, a group or everything shown as JSON to your Downloads folder. Bodies are kept exactly as sent. Property values are written as text, with the type of those that are not text. Binary bodies are Base64.
- **Import** an exported file into a queue or topic, to replay a production failure in a test system or the emulator.
- **Copy messages to another namespace**: the ones you tick, to a queue or topic of another open namespace. The originals stay where they are.
- **Send** a message, including to queues that require a session ID, with a subject and custom properties that are text, numbers or true/false. The body box has room for many lines, and **Format JSON** puts one value on each line. The type matters: a filter such as `amount > 100` never matches a number sent as text.
- **Schedule** a message for later, and cancel it before it is delivered, one by one or all of a queue. Azure does not list what is scheduled on a topic, so note the number you get there: it is the only way to cancel it.
- **Templates**: save a message and send it again later, with a fresh ID or time filled in.
- **Edit and resend** a copy of an active message, also without its subject or some of its properties. The original stays where it is.
- **Replay** a dead letter, edited or unchanged. The original is removed only after the broker has accepted the copy.
- **Replay a group**: all loaded dead letters with the same reason, in batches of 50. You can stop between batches. Refused messages are skipped and listed, and the replay stops if it is unclear whether a copy arrived. Ten copies are on their way at once, so after a lost connection it names the few messages to check. You can set or remove one custom property on every copy, such as a wrong tenant, or change one field of the JSON body. Only that value changes, so long numbers and the formatting stay as they were.
- **Move all messages** of a queue or subscription, waiting or failed, to another queue or topic of the same namespace. The order is kept, within each session too, and each original is removed only after its copy has arrived.
- **Try a replay first**: replay five messages of a group, see how many were handled and how many failed again, and only then replay the rest.
- **Delete chosen messages**: one, the ones you tick, or all with one reason, failed or waiting. To reach a message, the ones before it are locked for a moment. A failed message must be among the first 4,000, a waiting one among the first 500.
- **Purge** a dead-letter queue. You type its name to confirm, and it cannot be undone. Messages are deleted in batches of 500 and counted once the broker confirms them, and you can stop between batches.
- **Empty a live queue or subscription.** The dialog says how many messages are waiting, and no more than that are deleted, oldest first, so those that arrive later are normally kept. If another app receives at the same time, some of them can be deleted in place of the ones it took. Scheduled messages stay.
- **Sessions**: see which ones have messages, read or clear the state of one, and empty or move a queue that requires them. Messages that a receiver deferred are marked and can be deleted.
- **Create and edit** queues, topics and subscriptions: lock duration, expiry, maximum deliveries, sessions and duplicate detection. An edit changes only what you changed and keeps every other setting.
- **Pause** a queue, or stop only sending or receiving. **Forward** its messages, or only the failed ones, to another queue or topic. **Create another** one with the same settings.
- **Access policies** of a queue or topic: add, delete, renew keys, and copy a connection string. Keys are never shown or logged.
- **Filter** what a subscription receives, with SQL or with exact values, and change matching messages with an SQL action. It warns you when a filter such as `$Default` still lets everything through. Filters that it could not write back completely, such as those with numbers as property values, are only shown. **Try** a filter on the messages that are there before you save it.
- **Log of changes**: what BusMender changed, where and when, from the window, the command line or an AI assistant. Never message bodies or keys.
- **Delete** a queue, topic or subscription with everything in it. You type its name to confirm, and it cannot be undone.

Replay has one trap that is easy to miss. A queue with duplicate detection accepts a message whose ID it has already seen, then silently drops it. Replaying with the original ID would then delete the dead letter and deliver nothing. BusMender asks for a new ID when the target has duplicate detection, or when it cannot tell. A group replay gives every copy a new ID in those cases.

## What isn't built yet

- Access policies of the whole namespace
- Finding sessions that have a state but no messages
- Replaying a message that is not among the first 4,000 dead letters
- Microsoft Entra sign-in without the Azure CLI, and for Azure Government or Azure China
- A window for Linux, and saved connections on Linux

## How it compares

This is what the pages of the other tools said on 31 December 2026, and for Service Bus Explorer also its code. A dash means that we found no mention of it, not that it is certainly missing. If something here is wrong or out of date, please [open an issue](https://github.com/imdj360/busmender/issues).

| | BusMender 0.9 | [Dispatched](https://github.com/Horizon-Tech-doo/dispatched) 0.1 | [Busman](https://github.com/matiaspalomeque/busman) 0.1.42 | [PurpleExplorer](https://github.com/philipmat/PurpleExplorer) | [Service Bus Explorer](https://github.com/paolosalvatori/ServiceBusExplorer) 6.5 |
|---|:-:|:-:|:-:|:-:|:-:|
| Window for | Mac, and Windows as an experiment | Mac, Windows, Linux | Mac, Windows, Linux | Mac, Windows, Linux | Windows |
| Command line | Mac, Linux, and Windows as an experiment | ✅ | – | – | – |
| Tools for AI assistants | ✅ | ✅ more of them | – | – | – |
| Microsoft Entra sign-in | Through the Azure CLI | Built in | Through the Azure CLI | – | Built in |
| Dead letters by reason | ✅ | ✅ | ✅ | – | As a filter |
| Trace an ID through all queues | ✅ | – | ✅ | – | – |
| Replay a few first, then the rest | ✅ | – | ✅ | – | – |
| Notices replays that duplicate detection would drop | ✅ | – | ✅ | – | – |
| Compare two messages | ✅ | – | ✅ | In two windows | – |
| Compare two namespaces | ✅ | – | ✅ | – | – |
| Copy messages to another namespace | ✅ | Through a file | – | – | – |
| Try a filter before saving it | ✅ | – | – | – | – |
| Watch new messages arrive | ✅ | ✅ | – | – | ✅ |
| Sessions | ✅ | ✅ | Their state | – | ✅ |
| Cancel scheduled messages | ✅ | ✅ | – | – | ✅ |
| Access policies | ✅ | ✅ | – | – | ✅ |
| Log of changes | ✅ | ✅ | ✅ | – | – |

The others also do things that BusMender does not. Dispatched is in the app stores and searches with patterns. Busman warns when dead letters pile up. PurpleExplorer opens messages in windows of their own. Service Bus Explorer also handles Event Hubs, Relay and Notification Hubs, and imports and exports the setup of a whole namespace.

## How fast it is

The command line of BusMender 0.8.0 on a real Azure namespace (Standard tier), from a Mac at home on 31 December 2026. Each number is the median of 6 runs, and of 39 for starting:

| | Time |
|---|---|
| Start | 0.006 s |
| List queues and topics | 1.08 s |
| Read 50 dead letters | 0.35 s |
| Read 500 dead letters | 0.68 s |
| Count 500 dead letters by reason | 0.63 s |
| Delete 100 dead letters | 0.94 s |
| Replay 100 dead letters | 2.76 s |

Your numbers depend on your network and the distance to Azure. [bench/speed.py](bench/speed.py) repeats all of these except starting, and counts the messages after every deletion and replay.

## What Blood made easier

**Permissions are part of a function's type.** The code that reads a namespace declares that it needs `ServiceBusRead` and nothing else:

```blood
fn run_read(request: ReadRequest) -> ReadResult needs { sb_core.ServiceBusRead } {
```

Add a call that sends a message to that function, and it no longer compiles. Creating and deleting entities is a third permission, `ServiceBusAdmin`, so code that may send messages cannot delete a queue. Packages have limits too: `sb_core`, which parses connection strings and signs tokens, declares `caps: []` and has no access to the network or the disk. The read-only switch in the window is an ordinary runtime check, not a compiler guarantee.

**Tests swap the outside world.** The clock, the file system, HTTP and Service Bus are all services, so a test provides its own. The function above runs against an in-memory store in one test and a real AMQP connection in another.

**Unfinished work is a compile error.** A background task or a running test broker is a *linear* value: forget to stop it on any path, and the build fails.

**C fits in.** A package lists its C files and `blood build` compiles them. `blood test --asan`, `--ubsan` and `--tsan` check the Blood and C code together.

**The result is small.** The app is one 5 MB executable plus the Proton library.

## What Blood made harder

**There is no AMQP library.** The AMQP layer is about 3,500 lines of C, and none of Blood's guarantees apply inside it. Most of the hard bugs were there.

**C calls cannot be interrupted.** Network calls run on worker threads, so a slow broker does not freeze the window. But Blood can only cancel its own code, not a C call that is waiting for the network. If you quit while a send or replay is running, the app finishes it first; a waiting read is simply abandoned.

**The language still has gaps.** Function types cannot say which services they need, so code that hands out permissions has to sit next to the code that uses them. The `ui` text field cannot hide what you type, so a pasted key is visible until you connect. Its editor for several lines only draws text, so the caret, selection, wrapping and undo of the message body are written here, in `sb_app/text_box`.

**Everything can change.** Blood is pre-alpha and makes no compatibility promises before 1.0.

## Before you use it on real data

- It has been tested against Microsoft's emulator, a small test broker and a live Azure namespace on the Standard tier. Signing in with `az login` was tried there too, with one account that has the role "Azure Service Bus Data Owner".
- The automated tests use made-up Entra tokens against the test broker, as the emulator does not support Entra sign-in.
- Blood's own TLS package is unaudited, and the app uses it to list entities over HTTPS. That includes sending your key's signature or your Entra token, and an Entra token works for every Service Bus your account can use. AMQP connections use OpenSSL through Proton, or Windows' own TLS there, and both check the server's certificate.
- To find a message, replaying and deleting lock the ones ahead of it, up to 4,000 failed or 500 waiting messages, and then release the rest. In a long queue this takes a while, and if it is cut off, they stay locked until their locks expire.
- A saved connection string includes its key. macOS lets the build that saved it read it, and may ask for your permission after you rebuild the app. On Windows, every program that you run can read what is in your Credential Manager.
- The window and the command line for Windows were only tried on Windows 11 on ARM, with Microsoft's emulator and a live Azure namespace. The version for Intel and AMD ran there too, but not on such a computer yet, and its window was drawn without a graphics card. Signing in with `az login` was not tried on Windows, and the automated tests do not run there.

## How it is put together

```text
sb_core/         Pure logic: messages, connection strings, tokens, feeds, demo data
sb_client/       Talks to Service Bus
  csrc/          The C layer over Qpid Proton
  amqp_ffi       Blood bindings for the C layer
  mgmt_http      Lists Azure entities over HTTPS
  jobs           Reads and writes that run on worker threads
sb_vault/        Saved connections in the macOS Keychain or the Windows Credential Manager, through a little C
sb_app/          The app
  state          Everything on screen, and what each action does
  rules          Filters, and deleting entities
  schedule       Messages for later
  trial          Trying a replay on a few messages first
  move, trace    Moving messages, and following one ID through every queue
  delete         Deleting the messages that were ticked
  sign_in        What to do when nobody is signed in to Azure
  settings       What the app remembers between two starts
  connections    Opening, saving and deleting connections
  namespaces     The open namespaces, and switching between them
  import, copy_across   Sending the messages of a file, and copying to another namespace
  cancel_all     Cancelling everything that is scheduled
  templates      Saved messages
  changes        The log of changes
  compare, watch Two messages side by side, and new messages as they arrive
  compare_spaces, overview   Two namespaces side by side, and a report about a whole one
  try_filter     What a filter would match
  policies       Access policies
  sessions       Sessions and their states
  text_box       The editor for message bodies
  live           Hands work to the worker threads and applies the results
  views, sidebar, toolbar, message_table, inspector, theme   Drawing
  main           Command line, window and threads
  clicks/        Clicks through the window on a real namespace
sb_cli/          The busmender command line
sb_testbroker/   A small AMQP broker in C, used only by tests
sb_e2e/          Tests that run the app's logic against that broker
packaging/       Builds the downloads for Mac and Linux
Formula/         Installs those downloads with Homebrew
emulator/        Docker setup for Microsoft's emulator
bench/           Measures the speed of the command line
docs/            The guide and its pictures
```

The tests of a package are in its `tests/` folder. Run `blood check`, `blood lint` and `blood test` before you send a change.

### Test the window on Azure

One more test needs a real namespace. It clicks through the window, without showing it, and Microsoft's own library checks every result in Azure: that a replay stopped halfway loses nothing, that a move keeps every message and its order, that a filter lets the right messages through, that only the ticked messages are deleted, that sessions keep their order, and that nothing changes while Read-Only is on. It takes a few minutes. To also test copying to another namespace, put the connection string of a second test namespace in `BUSMENDER_SECOND_NAMESPACE`:

```sh
pip install azure-servicebus azure-identity
az login
python3 sb_app/clicks/run.py <namespace>.servicebus.windows.net
```

Use a namespace for tests, on the Standard tier or higher. The test creates queues and topics named `clicks-*` and deletes them at the end.

## License

[MIT](LICENSE)
