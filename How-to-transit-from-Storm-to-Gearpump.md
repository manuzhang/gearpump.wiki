This is a transition guide for users familiar with Storm to pick up Gearpump quickly. 

### Data structure

The main data structure in Storm is `Tuple`, which is a named list of values. That in Gearpump is `Message`. It has a `msg` field like values in `Tuple` and a special `timestamp` field. Gearpump tracks global low watermark to decide whether messages before a timestamp has all been received.

```scala
case class Message(msg: AnyRef, timestamp: TimeStamp = Message.noTimeStamp)
```

### Topology

The logic for a realtime application is packaged into a Storm topology, which is a graph of spouts and bolts that are connected with stream groupings

![topology](https://storm.apache.org/documentation/images/topology.png)

Application logic in Gearpump is described as a Directed Acyclic Graph (DAG). A DAG is a graph of processors connected with partitioners. 

 ![dag](http://www.gearpump.io/site/img/dag.png)
  
Spouts in Storm are source of streams and bolts processing of streams. Gearpump doesn't differentiate the two concepts and both of them are processors extending the same interface.

#### Spout 

This is a Storm Spout that send out random messages.
```java
public class RandomMessageSpout extends BaseRichSpout {

  private static final long serialVersionUID = -4100642374496292646L;
  public static final String FIELDS = "message";
  public static final String MESSAGE_SIZE = "message.size";
  public static final int DEFAULT_MESSAGE_SIZE = 100;

  private final int sizeInBytes;
  private long messageCount = 0;
  private SpoutOutputCollector collector;
  private String [] messages = null;
  private final boolean ackEnabled;
  private Random rand = null;

  public RandomMessageSpout(boolean ackEnabled) {
    this(DEFAULT_MESSAGE_SIZE, ackEnabled);
  }

  public RandomMessageSpout(int sizeInBytes, boolean ackEnabled) {
    this.sizeInBytes = sizeInBytes;
    this.ackEnabled = ackEnabled;
  }

  public void open(Map conf, TopologyContext context, SpoutOutputCollector collector) {
    this.rand = new Random();
    this.collector = collector;
    final int differentMessages = 100;
    this.messages = new String[differentMessages];
    for(int i = 0; i < differentMessages; i++) {
      StringBuilder sb = new StringBuilder(sizeInBytes);
      for(int j = 0; j < sizeInBytes; j++) {
        sb.append(rand.nextInt(9));
      }
      messages[i] = sb.toString();
    }
  }


  @Override
  public void nextTuple() {
    final String message = messages[rand.nextInt(messages.length)];
    if(ackEnabled) {
      collector.emit(new Values(message), messageCount);
      messageCount++;
    } else {
      collector.emit(new Values(message));
    }
  }


  @Override
  public void declareOutputFields(OutputFieldsDeclarer declarer) {
    declarer.declare(new Fields(FIELDS));
  }
}
```

A Gearpump source processor would be like 
```scala
class SOLStreamProducer(taskContext : TaskContext, conf: UserConfig) extends Task(taskContext, conf) {
  import org.apache.gearpump.streaming.examples.sol.SOLStreamProducer._
  import taskContext.output

  private val sizeInBytes = conf.getInt(SOLStreamProducer.BYTES_PER_MESSAGE).get
  private var messages : Array[String] = null
  private var rand : Random = null
  private var messageCount : Long = 0

  override def onStart(startTime : StartTime) : Unit = {
    prepareRandomMessage
    self ! Start
  }

  private def prepareRandomMessage = {
    rand = new Random()
    val differentMessages = 100
    messages = new Array(differentMessages)

    0.until(differentMessages).map { index =>
      val sb = new StringBuilder(sizeInBytes)
      0.until(sizeInBytes).foldLeft(sb){(sb, j) =>
        sb.append(rand.nextInt(9));
      }
      messages(index) = sb.toString();
    }
  }

  override def onNext(msg : Message) : Unit = {
    val message = messages(rand.nextInt(messages.length))
    output(new Message(message, System.currentTimeMillis()))
    messageCount = messageCount + 1L
    self ! messageSourceMinClock
  }

  // messageSourceMinClock represent the min clock of the message source
  private def messageSourceMinClock : Message = {
    Message("tick", System.currentTimeMillis())
  }
}

object SOLStreamProducer{
  val BYTES_PER_MESSAGE = "bytesPerMessage"
  val Start = Message("start")
}
```

One key difference is that Gearpump processors are message driven so a source processor needs to drive itself by sending message to `self`.

#### Bolt 

Now a bolt that receives and passes on the message

```java
public class ConstBolt extends BaseBasicBolt {
  private static final long serialVersionUID = -5313598399155365865L;
  public static final String FIELDS = "message";

  public ConstBolt() {
  }

  @Override
  public void prepare(Map conf, TopologyContext context) {
  }

  @Override
  public void execute(Tuple tuple, BasicOutputCollector collector) {
    collector.emit(new Values(tuple.getValue(0)));
  }

  @Override
  public void declareOutputFields(OutputFieldsDeclarer declarer) {
    declarer.declare(new Fields(FIELDS));
  }
}
```

To achieve the same with Gearpump processor
```scala
class SOLStreamProcessor(taskContext : TaskContext, conf: UserConfig) extends Task(taskContext, conf) {
  import taskContext.output

  override def onStart(startTime : StartTime) : Unit = {
  }

  override def onNext(msg : Message) : Unit = {
    output(msg)
  }
}
```

#### Grouping 

Grouping in Storm is similar to partitioners in Gearpump. `FieldsGrouping` in Storm is just like `HashPartitioner` in Gearpump. Gearpump even has brought in Storm's shuffle grouping as `ShuffleGroupingPartitioner`. Gearpump, however, does not have every mapping partitioner for grouping in Storm.

### Cluster

A Storm cluster consists of master and worker nodes. Nimbus on master node is responsible for distributing code around the cluster, assigning tasks to machines, and monitoring for failures. Supervisor on worker node starts and stops worker processes as necessary based on what Nimbus has assigned to it. Nimbus and the Supervisors coordinates through a Zookeeper cluster.

Each spout or bolt executes as many tasks across the cluster. Each Storm task corresponds to one thread of execution. Topologies execute across one or more worker processes. Each worker process is a physical JVM and executes a subset of all the tasks for the topology

![storm cluster](https://storm.apache.org/documentation/images/storm-cluster.png)

All instances in Gearpump cluster are actors. They are woven into an actor hierarchy through supervision. Gearpump has two cluster Actors, master and worker with similar functionality. The major difference is each application in Gearpump has its own AppMaster, which schedule tasks for workers and manages the states of application. That means applications in Gearpump are isolated. 

Each processor in Gearpump can also execute as many tasks across the cluster. The main difference is each task corresponds to one actor instead of one thread. A JVM process in is represented by Executor in Gearpump.

![gearpump cluster](http://www.gearpump.io/site/img/actor_hierarchy.png)



### Ordering and Guarantees 
Storm allows users to choose message delivery guarantees between
  
  1. at-most-once with ackers off
  2. at-least-once with ackers on 
  3. exact-once using Trident abstractions. 
  
Gearpump also allows users to choose between theses modes. At-most-once is the default mode. Users get at-least-once by using a `TimeReplaybleSource`. Exact-once implementation is ongoing. 


### DSL

Storm has DSL support for pClojure and other languages.

Gearpump comes with Scala DSL.

```scala
object WordCount extends App with ArgumentsParser{

  override val options: Array[(String, CLIOption[Any])] = Array.empty

  def submit(): Unit = {
    val context = ClientContext()
    val app = StreamApp("dsl", context)
    val data = "This is a good start, bingo!! bingo!!"
    app.source(data.lines.toList, 1).
      // word => (word, count)
      flatMap(line => line.split("[\\s]+")).map((_, 1)).
      // (word, count1), (word, count2) => (word, count1 + count2)
      groupByKey().sum.log

    val appId = context.submit(app)
    context.close()
  }

  submit()
}
```

### Command line client

* start cluster daemons
  storm:
 
        storm nimbus
        storm supervisor
        storm ui
    
  gearpump: 

	    master -ip xx -port xx 
	    worker
	    services  
          

* start an application
  storm: `storm jar topology-jar-path class ...`
  gearpump: `gear app -namePrefix <application name prefix> -jar <application>.jar <mainClass <remain arguments>>`
* kill an application
  storm: `storm kill topology-name [-w wait-time-secs]`
  gearpump: `gear kill -appid <application id>`
 
 
### Configuration

### Examples 

Wordcount in Storm

```java
public class WordCountTopology {

  public static void main(String[] args) throws Exception {

    TopologyBuilder builder = new TopologyBuilder();

    builder.setSpout("spout", new RandomSentenceSpout(), 5);

    builder.setBolt("split", new SplitSentence(), 8).shuffleGrouping("spout");
    builder.setBolt("count", new WordCount(), 12).fieldsGrouping("split", new Fields("word"));

    Config conf = new Config();

    if (args != null && args.length > 0) {
      conf.setNumWorkers(3);

      StormSubmitter.submitTopologyWithProgressBar(args[0], conf, builder.createTopology());
    }
  }
}

```

Wordcount in Gearpump

```scala
object WordCount extends App with ArgumentsParser {
  private val LOG: Logger = LogUtil.getLogger(getClass)
  val RUN_FOR_EVER = -1

  override val options: Array[(String, CLIOption[Any])] = Array(
    "split" -> CLIOption[Int]("<how many split tasks>", required = false, defaultValue = Some(1)),
    "sum" -> CLIOption[Int]("<how many sum tasks>", required = false, defaultValue = Some(1))
  )

  def application(config: ParseResult) : StreamApplication = {
    val splitNum = config.getInt("split")
    val sumNum = config.getInt("sum")
    val split = Processor[Split](splitNum)
    val sum = Processor[Sum](sumNum)

    // We use default HashPartitioner to shuffle data between split and sum
    val app = StreamApplication("wordCount", Graph(split ~> sum), UserConfig.empty)
    app
  }

  val config = parse(args)
  val context = ClientContext()
  val appId = context.submit(application(config))
  context.close()
}
```

### Running Storm over Gearpump

Gearpump has a experimental storm connector that allows existing Storm applications to be run on Gearpump without any code modifications. To submit a Storm application to Gearpump

   
    gear app -jar <storm_jar> org.apache.gearpump.experiments.storm.StormRunner -storm_topology <storm_topology> -storm_args <topology_arguments> -storm_config <storm_config>
    


## References
1. https://storm.apache.org/doc-index.html
2. http://www.gearpump.io/site/#