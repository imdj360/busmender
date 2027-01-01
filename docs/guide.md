# Using BusMender

This guide starts with a five-minute tour on sample data, so you need no Azure account for the first part. After that, look up what you need:

- [Take the tour](#take-the-tour)
- [Connect to Azure](#connect-to-azure)
- [Work with several namespaces](#work-with-several-namespaces)
- [Find out why messages failed](#find-out-why-messages-failed)
- [Search the messages](#search-the-messages)
- [Follow one order through all queues](#follow-one-order-through-all-queues)
- [Watch a queue](#watch-a-queue)
- [Compare two messages](#compare-two-messages)
- [Send failed messages again](#send-failed-messages-again)
- [Delete failed messages](#delete-failed-messages)
- [Empty a live queue](#empty-a-live-queue)
- [Work with sessions](#work-with-sessions)
- [Send and schedule messages](#send-and-schedule-messages)
- [Save messages to a file](#save-messages-to-a-file)
- [Send the messages of a file](#send-the-messages-of-a-file)
- [Copy messages to another namespace](#copy-messages-to-another-namespace)
- [Compare two namespaces](#compare-two-namespaces)
- [Save an overview of a namespace](#save-an-overview-of-a-namespace)
- [Use the same queues in Microsoft's local emulator](#use-the-same-queues-in-microsofts-local-emulator)
- [Create and change queues, topics and subscriptions](#create-and-change-queues-topics-and-subscriptions)
- [Pause, forward and copy settings](#pause-forward-and-copy-settings)
- [Access policies](#access-policies)
- [Choose what a subscription receives](#choose-what-a-subscription-receives)
- [See what BusMender changed](#see-what-busmender-changed)
- [Keyboard shortcuts](#keyboard-shortcuts)
- [When something does not work](#when-something-does-not-work)
- [From the command line](#from-the-command-line)
- [On Windows](#on-windows)

To install BusMender, see [Download](../README.md#download) and [Build it](../README.md#build-it) in the README.

## The words Azure uses

| Word | What it means |
|---|---|
| **Queue** | A waiting line. Each message goes to one receiver. |
| **Topic** | A place to send messages that several programs want. It keeps no messages itself. |
| **Subscription** | One program's own copy of what arrives at a topic. |
| **Dead letter** | A message that failed and was put aside. BusMender lists these under **Failed**. |
| **Session** | Messages that belong together, such as those of one order. One receiver at a time handles them, in order. |
| **Deferred** | A receiver set the message aside to fetch it later. BusMender marks these **Set aside**. |

## Take the tour

1. Open BusMender and click **Try It with Sample Data**. Nothing you do now touches Azure.
2. The list on the left shows queues first, then topics with their subscriptions. The numbers count waiting and failed messages, in the colours of the two labels above the list. Click **orders**.
3. The middle shows the failed messages of that queue, grouped by reason. Click a message, or move with the arrow keys.
4. The right side shows that message. **Failure** says why it failed, with the body below it. **Properties** shows everything else.
5. **Replay to Queue** is grey, because BusMender starts read-only. Click **Read-Only ON** at the top right. It now says **Write Unlocked**.
6. Click **Replay to Queue**. The message leaves **Failed**, and **Waiting** goes up by one. That is the whole idea: find out what went wrong, fix it, and send the message again.

![BusMender with a failed order, the reason, and its body](screenshot.png)

To give a column more room, drag the line next to it. Click ◐ at the top right for light colours. BusMender remembers both.

The small ⧉ buttons on the right copy the message ID, the error, the body or a property.

## Pin the queues you work with

In a long list, pin the few queues you need. Open a queue or subscription, click **···** at the top right, then **Pin** and its name. It now also appears under **Pinned**, at the top of the list on the left. The list below stays complete.

A pinned row works like any other. A subscription shows the name of its topic below its own. To pin a whole topic, open one of its subscriptions, click **···**, then **Pin topic**. The pinned topic shows all its subscriptions.

To unpin, click the ★ on the row, or choose **Unpin** in the same menu. The search box applies to the pinned rows too.

BusMender remembers pins for each namespace, however you sign in to it. When a pinned queue is gone, its row is hidden, and it comes back if a queue with that name is made again. Deleting it in BusMender removes the pin. Pins in the sample data are forgotten when you quit.

## Connect to Azure

Click **Connect** at the top right. There are two ways:

- **With your Azure account.** Install the [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli) and run `az login`. Then type the address of your namespace, such as `myns.servicebus.windows.net`. When you sign in with another account later, BusMender uses that one from then on. Your account needs the role **Azure Service Bus Data Owner**. Being Owner of the subscription is not enough.
- **With a connection string.** In the Azure portal, open your namespace, then **Shared access policies**, choose a policy and copy its primary connection string. Paste it into BusMender. It contains a key, so treat it like a password.

![The Connect dialog with three saved connections](guide-connect.png)

Fill in a name to keep the connection in the macOS Keychain. You can save as many as you like, and open one with **Open**.

Every connection to Azure starts read-only. You can look around, and nothing can be sent, changed or deleted until you click **Read-Only ON**.

## Work with several namespaces

Click **Connect** again to open another namespace. It appears in the list on the left, below the first.

![Three namespaces in the list, one of which cannot be opened](guide-namespaces.png)

- **Switch:** click a queue or subscription of any namespace. The highlighted name is the one you are in. It is also at the top of the window, and below the name of the open queue.
- **Search:** the search box above the list looks in all of them.
- **Make room:** click the name of a namespace to fold it away. Click ✕ to close it. That deletes nothing.
- **Read-Only:** each namespace has its own lock. 🔒 means that nothing can be changed there, ⚠ that changes are allowed. You can keep production locked while you work in a test namespace.
- **Refresh** reads the numbers of all of them again.

A replay or delete that is running goes on in its own namespace when you open another.

The sample data goes away when you connect to a real namespace.

**The next time you start BusMender,** it opens the same namespaces again, read-only. It remembers the names of saved connections and the addresses you typed, but never a key. A connection string that you did not save has to be pasted again. macOS may ask whether BusMender may read a saved connection. To start with the sample data instead, click **Connect**, then **Demo Mode**, and close your namespaces with ✕ before you quit.

## Find out why messages failed

Click a queue or subscription, then **Failed** above the messages. They are grouped by reason, with the most common one first. Click a reason to fold its messages away.

Common reasons:

| Reason | What usually happened |
|---|---|
| `MaxDeliveryCountExceeded` | The receiver tried several times and failed each time. Look for an error in the receiver around the time the message arrived. |
| `TTLExpiredException` | Nobody received the message before it expired. |
| Anything else | The receiver put the message aside itself. The text below the reason is from that program. |

### MassTransit, NServiceBus and CloudEvents

These write facts about a message into its properties or body. BusMender shows them in a block: the message type, who sent it, the queue where it failed, the time, and the exception with its stack trace. Use the copy buttons to copy the exception or the stack trace. You only see what the message holds, and the **Properties** and **Body** tabs still show everything as it is.

Both MassTransit and NServiceBus usually move a failed message to an ordinary queue, not to the dead letters. For MassTransit it is the queue name with `_error`, and for NServiceBus it is `error` unless you chose another name. Open that queue and click **Waiting**. The block is then above the body. For dead letters it is on the **Failure** tab.

When these frameworks use the dead letters, they all have the same reason, or none. BusMender then groups them by the exception, such as `System.TimeoutException`, so that you can replay only those.

![The message type, sender, queue and exception of a failed NServiceBus message](guide-framework.png)

BusMender shows the queue where a message failed, but does not send the message back to it. An envelope in a body larger than 256 KB, or in a compressed body, is not read.

A body that was compressed with gzip, zlib or deflate is shown unpacked, up to 1 MB. **Show raw** shows the original bytes as Base64. Replaying and saving always use those. The search does not look inside compressed bodies.

BusMender loads 50 messages at a time. Click **Load more** at the end of the list for the next ones. The numbers next to the reasons only count what is loaded.

Looking at messages does not lock or remove them, so you can do this while other programs are working.

## Search the messages

The search box above the messages looks for text: an ID, a reason, or anything in the body or the properties. It searches the messages that are loaded, so click **Load more** first if you need to look further.

You can also ask for conditions. Write a name, a sign and a value, without spaces between them. A message has to meet all of them.

| You type | You see messages |
|---|---|
| `tenant=acme total>100` | of tenant `acme` with a total above 100 |
| `reason="Timed out"` | that failed for exactly this reason |
| `error~billing` | whose error contains `billing` |
| `tries>=5` | that were tried 5 times or more |
| `order.lines[0].sku=X-1` | whose first order line has this product |
| `status!=done` | whose status is not `done`, or that have none |
| `subject=""` | without a subject |
| `"a=b"` | that contain the text `a=b` |

- **The signs** are `=`, `!=`, `>`, `<`, `>=`, `<=`, and `~` for "contains".
- **The names** are `id`, `correlation`, `session`, `subject`, `reason`, `error`, `type`, `tries` and `seq`, then the custom properties, then the fields of a JSON body. When a property and a body field have the same name, write `prop.type` or `body.type`. In a JSON body, capital letters matter.
- **How to check:** below the list it says, for example, "3 shown, matching 2 conditions". If it does not mention conditions, BusMender looked for the text as you typed it.

**Take care with `!=` before you delete.** If you mistype the name, no message has it, so all of them match.

## Follow one order through all queues

Programs that work together often give their messages the same **correlation ID**. BusMender can find every message with that ID, wherever it is.

1. Click a message, then **Trace** on the right. Or click **Trace ID…** at the top right, paste an ID and press Return.
2. BusMender lists the messages with that ID from all queues and subscriptions, waiting and failed, oldest first.
3. Click one to open it in its queue.

![Three messages with the same correlation ID, in two queues and a subscription](guide-trace.png)

It also finds the message that has this ID as its own message ID, which is often the one that started it all.

- **Only messages that are still there can be found.** A message that a receiver has finished is gone.
- **Long queues:** BusMender searches the first 500 waiting and the first 500 failed messages of each queue. It names the queues that hold more, and **Search Further** goes on from there.
- Only the namespace that you are in is searched.

## Watch a queue

Click **Watch**, next to **Refresh**. Every 5 seconds, BusMender looks for new messages and marks them **New**. It does not lock any.

Messages that a receiver takes stay in the list until you click **Refresh**, so you can still read them. Watching stops when you open something else, click **Watching**, or after 30 minutes. When not all messages are loaded yet, BusMender loads them first. A list of more than 1,000 messages is too long to watch, and BusMender says so.

## Compare two messages

Did one order work and the next one fail? Tick both and click **Compare** below the list. The older message is on the left.

![Two orders side by side, with the fields and lines that differ](guide-compare.png)

First you see the fields and properties that differ, then the bodies line by line. In JSON, the order of the fields does not count as a difference. **Copy Differences** copies all of it as text.

## Send failed messages again

First make sure that the cause is fixed. Otherwise the messages will fail again.

- **One message:** click it, then **Replay to Queue**.
- **One message, repaired:** click it, then **Edit & Resend**. Change the body on the right and click **Replay Message**. If the body is one long line, click **Format JSON** first. Everything you do not see in the dialog is kept.
- **Every message with the same reason:** click **Replay all** next to the reason. BusMender says how many there are before it starts. You can click **Stop** at the bottom while it runs. It then finishes its current batch of up to 50 messages, and the rest stay where they are.
- **The same small repair for all of them:** in that dialog, click **Change a Property…**. Type the name of a custom property and its new value, or choose **Remove** to leave it out. Every copy gets the change, and everything else stays as it was. BusMender says how many of the messages have that property now, so you notice a typing mistake. This works with **Try 5 First** too.
- **A wrong value in the body of all of them:** click **Change a Body Field…** in the same dialog. Type the field, such as `status`, `customer.city` or `items[0].sku`, and the new value. BusMender shows which values are there now, and the difference in the first message. Only that value changes, and every other character of the body stays. Messages without the field, or without a JSON body, stay in the failed list.
- **Try a few first:** when a reason has more than five messages, the same dialog also has **Try 5 First**. BusMender replays five and waits. A bar above the messages tells what became of them: **handled**, **still waiting**, or **failed again**. Your receiver may need some time, so click **Check Again** now and then. Then click **Replay Other** for the rest, or **Stop** to leave them where they are. Nothing else can be changed until you choose.

![BusMender asks before it replays twelve messages, and offers to try five first](guide-replay.png)

![After a trial, the bar says that one copy failed again, one is still waiting and three were handled](guide-trial.png)

BusMender removes a failed message only after Azure has accepted the new copy.

**Moving everything somewhere else:** open the queue, choose **Waiting** or **Failed**, then click **···** at the top right and **Move All Waiting…** or **Move All Failed…**. Choose the queue or topic to move the messages to. BusMender says how many it will move, and messages that arrive later stay where they are. The oldest go first, scheduled messages stay, and you can click **Stop** at the bottom. If the target refuses a message, for example because it is full, the move stops there and the rest stays. Messages that a receiver [set aside](#the-words-azure-uses) stay too. In a queue with sessions, the messages of each session keep their order.

![The menu behind the three dots, with settings, moving and deleting](guide-menu.png)

**Replaying from a subscription** sends the message to the topic, so *every* subscription of that topic receives it. The button says so.

**When BusMender asks for a new message ID:** some queues drop a message when they have already seen its ID. A replayed message would then disappear. Choose **Replay with New ID**.

## Delete failed messages

**One message:** click it, then **Delete…** next to its name.

**Several messages:** tick the boxes in front of them. The box next to a reason ticks all its messages, and the one at the top ticks everything in the list. Then click **Delete…** below the list. Messages that your search hides are never deleted, even when you ticked them before.

![Two ticked messages, with Delete and Clear below the list](guide-delete.png)

**All of them:** open the queue and choose **Failed**. Click **···** at the top right, then **Delete All Failed…**. Type the name of the queue, and click **Delete All**. This removes *all* failed messages of that queue, also those that are not loaded or are hidden by a search. It cannot be undone, so [save them to a file](#save-messages-to-a-file) first if you may need them.

## Empty a live queue

These are messages that your apps have not processed yet, so be sure that nobody needs them. This works for a subscription too. To delete only some of them, choose **Waiting** and tick them, as [above](#delete-failed-messages).

1. Open the queue and choose **Waiting**.
2. Click **···** at the top right, then **Delete All Waiting…**. The dialog says how many messages it will delete.
3. Type the name of the queue and click **Delete All**.

BusMender deletes that many messages, the oldest first. Messages that arrive later are normally kept, but if another app is receiving at the same time, some of them can be deleted in place of the ones it took. Scheduled messages stay. It cannot be undone, so [save the messages to a file](#save-messages-to-a-file) first if you may need them.

Messages that a receiver [set aside](#the-words-azure-uses) stay as well. To delete one, tick it. In a queue with sessions, a session that a receiver is using stays. BusMender says so, and you can run it again later.

## Work with sessions

A queue with an **S** next to its name requires sessions. Click **···** and then **Sessions…** to see which ones have messages, and how many are waiting, set aside or failed. Click one to see only its messages.

![The sessions of a queue, with the state of one of them](guide-sessions.png)

An app can store a note with a session, for example how far it got. **Show State** shows it. This takes the session for about a second, so a receiver may have to wait. That is why **Read-Only** has to be off. It does not work while a receiver is using the session. **Clear State…** removes the note, and the app that handles the session loses what it stored there.

Azure does not list sessions. BusMender finds them by looking at the first 1,000 waiting and 1,000 failed messages, so a session without messages does not show up.

## Send and schedule messages

Click **+ Send** at the top right and fill in the queue or topic and the message body. **Format JSON** puts one value of the body on each line, which changes the spaces and line breaks that are sent but none of the values. ⌘Z takes it back.

![The dialog that sends a message, with its fields on the left and the body on the right](guide-send.png)

To send it later, fill in **Deliver At** with a delay such as `30m`, `2h` or `1d`, or with a time such as `2027-01-15T08:00:00Z`. That time is in UTC.

**Custom Properties** are values next to the body that filters can use. Click **+ Add** and fill in a name and a value. The button between them sets the type: **Text**, **Number** or **True/False**. Choose **Number** for a filter such as `amount > 100`, because it never matches text. In **Edit & Resend**, the copy keeps the properties of the original. Add one with the same name to change it, or click **Remove** to leave one out. To send the copy without a subject, empty that field. The other fields keep their original value when you empty them.

A scheduled message is listed under **Waiting**. To cancel it, click it and then **Cancel Message…**.

**All of them:** click **···** and then **Cancel All Scheduled…**. BusMender looks for them and shows how many there are, with the first and last time. Type the name of the queue and click **Cancel All**. This deletes them for good. Up to 5,000 go at once, so run it again for more. If one is delivered in that same minute, Azure may still answer that it was cancelled.

Topics are different: Azure does not list what is scheduled on them. BusMender shows you a number when you schedule one. Keep it, as it is the only way to cancel that message.

To send a copy of a waiting message, click it and then **Edit & Resend**. The original stays.

### Templates

Do you often send the same test message? Fill in the dialog and click **Save as Template…**. Later, click **Template** and choose it. Everything is filled in except the queue and the delivery time.

Write `{{guid}}` for a new unique ID and `{{now}}` for the current time, in the body or the message ID. They are filled in when the message is sent.

Templates are saved on your Mac with the message body, in `~/Library/Application Support/BusMender/templates.json`. Only you can read that file, but do not put passwords in it.

## Save messages to a file

Everything is saved as JSON in your Downloads folder.

- **Export** on the right saves the message you see.
- **Export** next to a reason saves the messages with that reason.
- **Export** with a number, next to the search box, saves everything that is loaded and matches your search.

## Send the messages of a file

This sends what you exported before, for example to try the failed messages of production in a test system.

1. Click the queue or topic that should receive the messages, and turn **Read-Only** off. For a subscription, the messages go to its topic, so every subscription of that topic gets them.
2. Click **···** at the top right, then **Import Messages…**.
3. Click **Choose File…**, or type the path and click **Read**. BusMender tells what the file holds, and has sent nothing yet.
4. Click **Send**. You can click **Stop** at the bottom while it runs. It then finishes its current batch of up to 50 messages.

![The import dialog, which says that the file holds 12 messages](guide-import.png)

- **What is sent:** the body, the message ID, correlation ID, session ID, content type, subject and custom properties. The reason a message failed is left out, and it gets a new number and arrival time.
- **Message IDs:** they stay the same, unless you tick **Give the messages new IDs**. When the queue discards messages with an ID it has seen before, BusMender always gives new ones.
- **What is different:** dates among the properties are sent as text. Messages that were scheduled are sent at once. The rare messages with an AMQP value as body are skipped.
- **Limits:** a file can hold 10,000 messages and 100 MB. When one message in it is wrong, BusMender says which one and sends nothing.

A file that you wrote yourself works too. The smallest one is `[{"body": "hello"}]`.

## Copy messages to another namespace

This puts copies of messages in a queue or topic of another namespace, for example from production into test. The originals stay where they are.

1. [Open both namespaces](#work-with-several-namespaces). The one you copy from can stay read-only. Turn **Read-Only** off in the other one.
2. Tick the messages, and click **Copy to…** below the list.
3. Choose the namespace, then the queue or topic, and click **Copy**.

![The dialog that copies three failed messages to another namespace](guide-copy.png)

**The copies hold the real content, including any personal data.** Check that it may be in the other namespace.

A copy keeps the body, properties, IDs, session and time to live, but not the reason it failed. When the target discards messages with an ID it has seen before, the copies get new IDs. Copying the same messages again then adds nothing. **Stop** at the bottom ends it after the current batch of up to 50 messages. The sample data cannot be copied.

## Compare two namespaces

Does it work in test, but not in production? A setting or filter that differs is often the reason.

1. [Open both namespaces](#work-with-several-namespaces). Both can stay read-only, as comparing changes nothing.
2. Click **···** at the top right, then **Compare Namespaces…**. This is only there while two namespaces are open.
3. Choose the other namespace if there are several. To compare only a part, type what the names have in common.
4. Click **Compare**. **Stop** ends it early and shows what was found until then.

![Two namespaces compared: queues that only one has, a missing filter and three settings that differ](guide-spaces.png)

You see which queues, topics and subscriptions only one of them has, and which settings and filters differ. Messages and their counts are left out.

To pass it on, click **Save Report**. It saves a web page in your Downloads folder that opens in any browser, so you can send or print it. **Copy Report** copies the same as plain text. Both hold the names of your queues and your filters, but no keys and no messages.

- When a whole topic is missing, its subscriptions are not listed one by one.
- SQL filters are compared as text. Two that mean the same but are written in another way show up as different.
- If something could not be read, for example because your account may not see it, it says so. It is never shown as missing or as the same.

The command line can do this too, for example before a release: `busmender compare --saved production --to-saved test`. It ends with 0 when nothing differs, 1 when something does, and 2 when it could not read everything. Add `--json` to use the result in a script, or `--html > report.html` for the web page.

## Save an overview of a namespace

Click **···** at the top right, then **Save Overview**. BusMender reads the whole namespace and saves a web page about it in your Downloads folder: every queue, topic and subscription with all settings, the filters, and what forwards to where. Use it as documentation, for a handover, or to keep how things were before a big change. You can go on working meanwhile; the bottom of the window says when it is ready.

The page starts with **Things to check**, if there are any: a forward to a queue that is missing or paused, forwarding in a circle, filters that have no effect, a topic without subscriptions, and settings that may surprise you.

**How messages flow** draws the topics with their subscriptions, and what forwards to where. Click a box to go to its settings.

![Topics, subscriptions and queues joined by arrows, with a missing and a paused queue marked](guide-map.png)

It holds no messages, no message counts and no keys. It does hold the names of your queues, your filters and your user metadata, so share it with care.

On the command line, `busmender overview --html > overview.html` does the same, and `--json` is for scripts. `busmender check` only tells what to check, together with failed messages and messages that nobody can receive. It ends with 0 when there is no problem, 1 when there is one, and 2 when it could not read everything.

## Use the same queues in Microsoft's local emulator

Microsoft's [Service Bus emulator](https://learn.microsoft.com/azure/service-bus-messaging/overview-emulator) runs on your own computer. It reads its queues from a file, `Config.json`, which is a lot of work to write by hand. Click **···** at the top right, then **Save for Emulator**. BusMender writes that file for the namespace that is open: queues, topics, subscriptions, filters and forwards, without messages or keys. Give it the name `Config.json` where your emulator looks for it.

The emulator can do less than Azure, and does not start when a value is too high. BusMender lowers those values, and saves a second file that says what differs:

- Messages are kept for at most 1 hour, duplicates are found for at most 5 minutes, and a message is tried at most 10 times.
- Nothing is paused, partitioned or deleted when unused. Size limits and user metadata are left out.
- Forwards to another namespace, or to a queue that does not exist, are left out.
- It takes at most 50 queues and topics, and for each topic 50 subscriptions and 70 SQL filters. For a larger namespace, choose a part on the command line.

On the command line, `busmender export-emulator > Config.json` writes the file and prints what differs. `--filter orders` takes only the queues and topics with `orders` in their name.

## Create and change queues, topics and subscriptions

Click **+ New** above the list on the left and choose **Queue**, **Topic** or **Subscription**. To change a queue or subscription, open it, click **···** and then **Settings…**. For a topic, click **Settings** next to its name. Only what you changed is sent to Azure.

| Setting | What it does |
|---|---|
| **Lock duration** | How long a receiver may work on a message before someone else gets it. At most `5m`. |
| **Messages expire after** | How long a message may wait, such as `14d`, or `never`. |
| **Max deliveries** | How often a message may fail before it is moved to Failed. |
| **Dead-letter expired messages** | Moves expired messages to Failed. When this is off, they are deleted. |
| **Require sessions** | Messages with the same session ID are handled in order. |
| **Detect duplicates** | Drops a message when its ID was seen before. |

The last two can only be chosen when you create something. Azure does not let you change them later.

To delete one, click **Delete…** in its settings and type its name. Everything in it is deleted too.

## Pause, forward and copy settings

Open the settings: click **···** and then **Settings…**, or **Settings** next to a topic.

![The settings of a queue, with its status and where it forwards messages to](guide-settings.png)

**Status**

| Status | What it does |
|---|---|
| **Working** | The normal state. |
| **No receiving** | New messages come in, but no app gets them. Use this to stop a broken receiver without losing anything. |
| **No sending** | Apps can empty the queue, but nothing new comes in. |
| **Paused** | Neither. You can still look at the messages. |

A queue that is not fully working is marked in the list.

**Forward messages to** passes every message on to another queue or topic of the same namespace. The queue itself then stays empty. **Forward failed messages to** collects the failed messages of several queues in one place. Leave a field empty to stop forwarding. A queue with sessions cannot forward its messages. When Azure cannot deliver a message to the target, for example because that is paused, it puts the message under **Failed** of the queue it came from.

**New With These Settings…** creates another queue, topic or subscription that works the same way. Type a name and click **Create**. Settings that BusMender does not show, such as the size limit, are copied too. Messages, access policies, the status and the filters of a subscription are not.

## Access policies

An access policy is a name with keys that lets an app use one queue or topic, and nothing else. Open its settings and click **Access Policies…**.

![The access policies of a queue, with their rights](guide-policies.png)

- **Add one:** type a name, tick what the app may do, and click **+ New Policy**. **Manage** includes the other two.
- **Copy Connection String** puts it on the clipboard for the settings of your app. It holds a key, so treat it like a password. BusMender never shows a key and never writes one down.
- **New Keys…** replaces both keys, for example when one got out. Apps that use the old ones stop working.

Subscriptions have no policies of their own. Those of the whole namespace are in the Azure portal.

## Choose what a subscription receives

Open a subscription, click **···** and then **Filters…**. A message arrives when *at least one* filter matches.

A new subscription has a filter named `$Default` that lets everything through. **As long as it is there, your own filters have no effect.** Add yours first, then delete `$Default`.

![A new SQL filter that also changes the messages it matches](guide-filter.png)

There are two kinds:

- **SQL**, such as `amount > 100 AND region = 'eu'`
- **Match**, for exact values, such as `sys.Label=OrderCreated, tenant=acme`

Names such as `amount` are properties of the message, not fields in its body. `sys.Label` is the subject.

**Try It** shows what the filter would do before you save it. BusMender checks it against messages that are still in the subscription, and in others of the same topic. It shows how many match, with examples of both. The check runs on your Mac and changes nothing. If it cannot judge something, it says so, and Azure always has the last word.

**Change matching messages** is optional. `SET priority = 'high'` adds that property to every message that this filter lets through.

## See what BusMender changed

BusMender writes down every change it makes to a namespace: what was done, where, how many messages, and how it ended. That includes changes from the command line and from AI assistants. Only a command that you interrupt with Ctrl-C is missing, although a part of it was done. Click **···** and then **Log of Changes…**.

It never writes down message bodies, the values of properties, or keys. The file is `~/Library/Application Support/BusMender/changes.jsonl`, `~/.local/share/busmender/changes.jsonl` on Linux, or `%LOCALAPPDATA%\BusMender\changes.jsonl` on Windows, and only you can read it.

## Keyboard shortcuts

| Key | What it does |
|---|---|
| ↑ and ↓ | Previous or next message |
| ⌘F | Search the messages in the list |
| ⌘R | Refresh |
| Escape | Close the dialog, without saving |

## When something does not work

**The buttons are grey.** Read-Only is on. Click **Read-Only ON** at the top right. If it already says **Write Unlocked**, an earlier change is still running, or a [trial](#send-failed-messages-again) waits for you to choose.

**The list is empty, but the queue has messages.** Look at the other tab, **Waiting** or **Failed**. Also clear the search box: it stays filled in when you open another queue.

**Signing in fails.** When you are not signed in, BusMender shows the command to run. Copy it, run it in Terminal, and click **Try Again**. If Microsoft says that your account does not exist in the tenant, which happens with personal accounts such as outlook.com, name your tenant: `az login --tenant <your tenant ID>`. The Azure portal shows the ID under **Microsoft Entra ID**. If you still cannot connect, check the role with your administrator: it has to be **Azure Service Bus Data Owner**, and it can take a few minutes before a new role works.

**You may only read one queue.** Type its full address, such as `myns.servicebus.windows.net/orders`. That works with the smaller role **Azure Service Bus Data Receiver**.

**macOS says it cannot check BusMender.** See [Download](../README.md#download).

**Azure refuses a change.** The reason from Azure is in the dialog or at the bottom of the window.

## From the command line

`busmender` does most of this without a window, for example in scripts. See [the README](../README.md#from-the-command-line), or run `busmender help`.

Connections that you saved in the window also work here: `busmender list --saved prod`. To save one without the window, copy the connection string and run `pbpaste | busmender save prod`. `busmender saved` lists the names, and `busmender forget prod --yes` removes one.

## On Windows

BusMender is new on Windows, so try it on a test namespace first.

Unpack the zip file, for example to `C:\Tools`, and keep its files together. Then open `BusMenderApp.exe`. Everything in this guide works there as on a Mac, with Ctrl where it says ⌘. Connections are saved in the Windows Credential Manager. Windows may say that it protected your PC, as the program is not signed. If you trust the source of your copy, click **More info** and then **Run anyway**.

When the graphics card cannot draw the window, BusMender draws it without one. That is slower, and you can notice it while typing.

### The command line in PowerShell

1. Open PowerShell in the `busmender` folder and look at the sample data. This needs no network:

   ```powershell
   .\busmender list --demo
   .\busmender reasons orders --demo
   .\busmender peek orders --dlq --demo
   ```

   If Windows warns about an unknown publisher and you trust the source of your copy, run `Unblock-File .\busmender.exe`. The program is not signed.
2. In the Azure portal, copy the connection string of your namespace, as in [Connect to Azure](#connect-to-azure). Save it under a name, and use that from then on:

   ```powershell
   Get-Clipboard | .\busmender save test
   .\busmender list --saved test
   .\busmender peek orders --dlq --saved test
   ```

   Windows keeps it in the Credential Manager, encrypted for your Windows account. `.\busmender forget test --yes` removes it.

To sign in with your Azure account instead, install the [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli-windows), open a new PowerShell window, and run:

```powershell
az login
$env:BUSMENDER_CONNECTION_STRING = "myns.servicebus.windows.net"
.\busmender list
```

### Messages and files in PowerShell

Windows PowerShell 5.1, which comes with Windows, changes text that it passes on. It removes the quotes inside `--body '{"id": 1}'`, turns letters such as é into a question mark, and writes files with `>` that `busmender import` cannot read. BusMender cannot notice this, so a wrong message would be sent. Let `cmd` handle the files, as it changes nothing:

```powershell
# Send the text of a file. Save it as UTF-8 first, for example in Notepad.
cmd /c ".\busmender send orders --body - --saved test < message.json"

# Save messages to a file, and send them again later.
cmd /c ".\busmender peek orders --dlq --json --saved test > failed.json"
.\busmender import orders --file failed.json --saved test

# Save an overview as a web page.
cmd /c ".\busmender overview --html --saved test > overview.html"
```

## From an AI assistant

`busmender mcp` lets an assistant look at one namespace, with nine tools that cannot change anything:

- **Messages:** list the queues, topics and subscriptions, look at messages, count failures by reason, and follow one ID through all queues.
- **Why a message did not arrive:** check the whole namespace for mistakes, read the settings of an entity and the filters of a subscription, try a filter without saving it, and list the sessions that have messages.

It cannot see keys or the state of a session. The assistant, and the company that runs it, see what it reads. [The README](../README.md#from-an-ai-assistant) shows how to add it, and how to allow more.
