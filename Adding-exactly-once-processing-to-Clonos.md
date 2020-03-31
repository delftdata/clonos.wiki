# Highly-available Streaming

The standby-operators are currently able to take over execution of a failed operator and reconfigure connections. But they produce duplicate records to the downstream, which we want to avoid in order to provide exactly-once processing guarantees.

## Approach 1: RecordIDs

### Assumptions:
* Deterministic computations (no uses of random or physical time)
* Order insensitive computations
  - For any two input records coming from different input streams, the results given by the operator should be the same no matter the order in which they are received. (This means that general stateful operators are not allowed?) If one requires two events to be ordered, they should have the same key and be ordered in Kafka.
* Deterministic routing (no shuffle)

### Idea:

Each record in a stream carries a **unique** *RecordID*.
Operators that receive events coming from input sources generate a RecordID for each record.
Subsequent operators combine input RecordIDs into output RecordIDs. 
After a successful checkpoint RecordIDs are not required any more and they are garbage-collected.
Thus, they can be reused.

Operators can deduplicate records in each of their input streams using the RecordIDs.
This ensures that while replaying records during failure recovery, the same record is not processed twice. 

To guarantee that Records in a stream-epoch have unique recordIDs, each operator has to also detect the creation of duplicates in its outputs. If a duplicate is detected, a new ID is forcefully generated, and this relationship is stably synchronously recorded. This is expensive but rare. 

### Lineage based RecordID generation

Let IRD be Input RecordID and ORD be Output RecordID, H represent a hashing operation and let (+) be some commutative and distributative binary operation on RecordIDs (XOR or ADD). Different operator types will need to combine IRDs in different ways to generate their ORD. ORD will have the value of some function F of the input RecordIDs and other state the operator may maintain:

* Map: ORD = F(IRD) = IRD
* FlatMap: ORD = F(IRD, count) = H(IRD + count), where count counts how many records the FlatMap has produced.
* RollingReduction: ORD = F(IRD, RRI) = RRI (+) IRD, where RRI is a rolling (+) reduction of all previous RecordIDs. [Breaks order insensitive computation assumption]
* Window: ORD = F({Record.IRD | Record \in Window Pane}) = (+) {IRD | Record \in Window Pane}


### Issues

[[figs/reduce-counter-example.jpg]]

In this figure, a Rolling Sum operator is shown. It has an operator downstream from it, and two upstream operators, which are shown simply as queues. Each square in the queues is a record. Blue records have already affected the downstream causally (a corresponding output of Rolling Sum has been processed downstream).

On recovery of a failure of the "Rolling Sum" operator, the records from U_1 may all be replayed before the ones from U_2. Note that this is just one possibility. In fact, all order combinations may occur. In this particular example, the id generated for input U_1^n will be the same as pre-failure and thus will be deduplicated. While records U_1^{n+1} and U_1^{n+2} are completely new and will not be deduplicated downstream, but they will affect the reducers' current "reduction RecordID" (the id it keeps and reduces new input recordIDs into).  Thus, when the records U_2^n and U_2^{n+1} (whose corresponding output records have already been processed by the downstream) are processed by the Rolling Sum, they will produce completely new RecordIDs and won't be deduplicated downstream.

* What does this mean? 
  * Records may be processed twice.
  * The approach doesn't work for stateful order-sensitive operators (it does work for window operators). Although this is listed in our assumptions it seems to be a strong one impacting stateful operators, such as map and reduce. 
* What is the problem?
  * The order by which an operator will process elements.
* When does the problem manifest?
  * When an operator has more than one input channels.
* Why?
  * Although an operator is guaranteed to receive records from an input channel in the same order every single time (FIFO channel), there is no deterministic order that defines from which input channel records will arrive next (due to network aspects for instance).
If the abovementioned operator fails, replayed records may arrive to the failed operator's substitute in a different order creating a different state and making it infeasible to deduplicate seen records downstream of the failure.

    Currently, we are deduplicating records downstream of a failure. For order-sensitive operators, I don't think this will work because it doesn't capture the order of processed records by an upstream operator.


## Approach 2: Lineage Record Counters

We will track the offset of each input stream that led to a record being produced.  
Each record flowing from upstream operator U to operator O carries a vector clock C, which has an entry for every input stream of O, storing the latest records to causally affect this record. Thus C[i] is the latest record of input stream i that affects the record.

Operators keep the latest vector clock processed for every input stream. During recovery, downstream operators only start processing when the records they receive are newer than as the saved timestamp. 

This can be visualized as a lattice starting at the point of replay, where every path represents a possible order in which records may be delivered. If a downstream operator has a current timestamp of {U_1^m+2, U_2^{n+1}} and replay is starting from offsets m and n then downstream operators would start processing from the records in red:

[[figs/lattice.jpg]]

### Issues

Going back to the previous example, if again all the records from U_1 are replayed first, then the corresponding output records generated by input records U_1^{n+1} and U_1^{n+2} will not be processed at all by the downstreams, as they dont yet take into account records U_2^n and U_2^{n+1}.

Again, this means that we aren't completely doing exactly-once processing.


## Approach 3: Lineage Input Channel Counters

Since we know that we are going to receive from an input channel the same records as under normal execution and in the same order we can send downstream just the input channel (a number basically) of the input record(s) that produced an output record.
Then a starting standby operator can ask from downstream operators to provide it with the input channel information that they keep, assemble the information, count input channel occurences, and blindly discard a specific number of elements per channel.
This is like a lineage counter of records coming from each input channel in a way.

## Approach 4: Causal Logging
