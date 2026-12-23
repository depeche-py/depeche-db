# Data model

## Messages

The smallest unit of storage is a message. The content of messages is transparent
to Depeche DB. Every message needs two basic properties so that it can be stored
and processed: An `ID` of type UUID and a timestamp.


## Streams

A stream has a name and contains messages. The message store can contain as many
streams as you need.

```mermaid
flowchart TB
    subgraph stream-1
    msg11 --> msg12 --> msg13
    end
```
```mermaid
flowchart TB
    subgraph stream-2
    msg21 --> msg22
    end
```

Messages in a stream are ordered. Their position within the stream is called
`version`. The `version`s in a stream do not have gaps and are unique.

Usually, a stream will be relatively small because it only contains messages
concerning a single domain object.


## Message store

The message store contains multiple streams. Messages are assigned a global
position when they are added to a stream. This global position is unique but
there can be gaps (when transactions are rolled back). For messages `a` and `b`
within the same stream, it is guaranteed that if `a.version < b.version` then
`a.global_position < b.global_position` and vice versa.


## Aggregated streams

Because of the high granularity of the streams, it is not pratical to subscribe
to them directly. That is why there is the notion of an aggregated stream which
aggregates the messages from several streams. The selection of the origin streams
is done by match expressions, e.g. the expression `foo-%` will match streams
like `foo-1`, `foo-123` etc. An origin stream can be part of multiple
aggregated streams.

Aggregated streams consist of partitions. Messages from the origin streams
can be assigned to partitions by a user defined function. When a message is
added to a partition within an aggregated stream, it is **not** copied but linked
to. Thus, aggregated streams are rather light-weight on the storage size.

The partitions is what gives us the possibility of concurrency while processing
messages. You have to be careful when selecting a partition key or function.
Messages which must be processed in the order in which they occurred in need to
end up in the same partition.

Given these streams:
```mermaid
flowchart TB
    subgraph stream-1
    msg11 --> msg12 --> msg13
    style msg11 fill:#feaaaa
    style msg12 fill:#feaaaa
    style msg13 fill:#feaaaa
    end
    subgraph stream-2
    msg21 --> msg22
    style msg21 fill:#aafeaa
    style msg22 fill:#aafeaa
    end
    subgraph stream-3
    msg31 --> msg32
    style msg31 fill:#aaaafe
    style msg32 fill:#aaaafe
    end
```

The partitions of an example aggregated stream could look like this:

```mermaid
flowchart TB
    subgraph partition-1
      p11 --> p12 --> p31 --> p13 --> p32
      style p11 fill:#feaaaa
      style p12 fill:#feaaaa
      style p13 fill:#feaaaa
      style p31 fill:#aaaafe
      style p32 fill:#aaaafe
    end
```
```mermaid
flowchart TB
    subgraph partition-2
      p21 --> p22
      style p21 fill:#aafeaa
      style p22 fill:#aafeaa
    end
```

Messages are assigned a unique & gapless `position` within their partition. The
order of messages within a partition is based on their global position in the
message store. This cannot be guaranteed though, because transactions writing
to the messages store might be committed "out of order". The messages will be
out of order concerning their global position, if the aggregated stream is
updated between those commits.

### Lookback window

A transaction can commit a message with a lower global position than messages
which have already been added to the aggregated stream. To find such messages,
the aggregated stream looks back from its newest message when it is updated:
Every message in this window which is not part of the aggregated stream yet
is added. The length of the window is set by `lookback_for_gaps_hours`
(default: 6 hours).

- **Set the lookback to at least twice the time of your longest transaction
  that writes messages.** A message which is committed later than that can be
  outside of the window. It is never added to the aggregated stream, and there
  is no error.
- A backlog is not a problem: The window is relative to the newest message in
  the aggregated stream, not to the current time.

#### Out-of-order messages

Messages of one origin stream are added in the order of their versions. There
is one exception: A message which was skipped before can be found again, if the
window covers it later (e.g. after you have raised the lookback). At this
point, a later message of its origin stream can already be part of the
aggregated stream.

You can choose what happens to such a message with `out_of_order_policy`:

| Policy | Result |
|---|---|
| `OutOfOrderPolicy.DELIVER` (default) | The message is added. Consumers get it late and after the later messages of its origin stream. |
| `OutOfOrderPolicy.SKIP` | The message is never added. Consumers get the messages of each origin stream in order, but not this one. |

In both cases, a warning is logged and `on_out_of_order_message` is called, so
that you can monitor it:

```python
def count_out_of_order(message: OutOfOrderMessage):
    my_counter.increment(stream=message.aggregated_stream, delivered=message.delivered)

stream = store.aggregated_stream(
    name="my_stream",
    partitioner=...,
    stream_wildcards=["aggregate-me-%"],
    out_of_order_policy=OutOfOrderPolicy.SKIP,
    on_out_of_order_message=count_out_of_order,
)
```

The callback is called after the update has been committed, by the process
which updates the aggregated stream. With `SKIP`, every process reports a
skipped message once, so it can be reported more than once if you run multiple
processes.

The check only runs for messages which are found before the newest message of
the aggregated stream, so it costs nothing while the stream is up to date or
works on a backlog. With `SKIP`, the skipped messages are checked again by
every update for as long as they are inside of the lookback window. This gets
noticeable with thousands of skipped messages.

Please note that this example partitioning (which used the stream name as the
partition key) is only one possibility. Users can define how messages are
partitioned. Furthermore, you can create multiple aggregated streams which
contain the same or overlapping sets of messages with different partitioning
strategies. This allows you to tailor the aggregated streams - more
specifically their ordering and possible parallelism - to the needs of
different consumers.
