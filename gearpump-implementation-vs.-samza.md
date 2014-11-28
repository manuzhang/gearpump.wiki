This doc lists missing pieces of gearpump consumer and checkpoint implementations compared with samza.


## kafka consumer
* ~~fetchThreshold~~

>   Defines a low water mark for how many messages we buffer before we start executing fetch requests against brokers to get more messages. Increasing this parameter will decrease the latency between when a queue is drained of messages and when new messages are enqueued, but also leads to an increase in memory usage since more messages will be held in memory

* serializer / deserializer

* retry backoff strategy 
e.g. ExponentialSleepStrategy

* handle errors

* ~~ move from one thread to pull in from all partitions to a dedicated thread to pull from each partition~~
   (a thread to pull from a node)


