# Highly-available Streaming

The standby-operators are currently able to take over execution of a failed operator and reconfigure connections. But they produce duplicate records to the downstream, which we want to avoid in order to provide exactly-once processing guarantees.

## Approach 1: RecordIDs

Each record in a stream carries a **unique** *RecordID*.
Operators that receive events coming from input sources generate a RecordID for each record.
Subsequent operators combine input RecordIDs into output RecordIDs. 
After a successful checkpoint RecordIDs are not required any more and they are garbage-collected.
Thus, they can be reused.

Operators can deduplicate records in each of their input streams using the RecordIDs.
This ensures that while replaying records during failure recovery, the same record is not processed twice. 

Let IRD be Input RecordID and ORD be Output RecordID, H represent hashing, (+) is XOR:
* Map -- ORD = IRD
* FlatMap --  ORD = H(IRD + count), where count counts how many records the FlatMap has produced.
* RollingReduction -- ORD = RRI (+) IRD, where RRI is a XOR reduction of all previous RecordIDs.
* Window -- (+) the contents of a pane (key + window pair)

To guarantee that RecordIDs in a stream-epoch pair has unique recordIDs, each operator has to also detect the creation of duplicates in its output. If a duplicate is detected, a new ID is forcefully generated, and this relationship is stably recorded. This is expensive but rare. 

### Assumptions:
* Deterministic computations (no uses of random or physical time)
* Order insensitive computations (if strict order is needed, must have the same key)
* Deterministic routing (no shuffle)

### Issues

[[figs/reduce-counter-example.jpg]]
In this figure, the upstream operators of a Rolling Sum are shown as their output buffers. Each square is a record. Blue records have already affected the downstream causally (a corresponding output of Rolling Sum has been processed downstream).

On recovery of a failure of the "Rolling Sum" operator, the records from U_1 may all be replayed before the ones from U_2. Note that this is just one possibility. In fact, all order combinations may occur. In this particular example, the id generated for input U_1^n will be the same as pre-failure and thus will be deduplicated. While records U_1^{n+1} and U_1^{n+2} are completely new and will not be deduplicated downstream, but they will affect the reducers current "reduction RecordID" (the id it keeps and reduces new input recordIDs into).  Thus, when the records U_2^n and U_2^{n+1} (whose corresponding output records have already been processed by the downstream) are processed by the Rolling Sum, they will produce completely new RecordIDs and won't be deduplicated downstream.

What does this mean? 
* Records may be processed twice.
* We may break the monotonicity assumption of Rolling Sums (if the top output buffer has unit values, while the bottom one has values in the order of hundreds).


## Approach 2: Lineage Counters

## Approach 3: Causal Logging
