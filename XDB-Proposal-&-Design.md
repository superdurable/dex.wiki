# Overview
This docs will describe the overall design of the xdb project. It will starts with the goal of the project, 
and then the technologies that it will be building on top of as tech stack. Then it will go to the high level 
design of how all the components work together. Finally it comes with a background section, and a FAQ section. 

# Goal

## What is XDB
XDB is not a new database. It's "eXtending a database with an async programming model".

This means nothing will be dropped from the database that it extended from -- all the existing functionalities of a database will be kept. With this extension, a database will provide both synchronous and asynchronous programming experience. 

Internally, xdb utilize database CDC(change data capture) + message queue as implementation, which is a popular design pattern for async programming in the industry. Therefore, from another point of view, xdb creates an abstraction of this design pattern, so that users don't need to implement this pattern themselves(which requires to deal with a lot of low level details of a database). 

## Start from the problem
As of today, there are many excellent database products -- from SQL to NoSQL, and to even "NewSQL". They all 
provide "synchronous" APIs for applications. For example, a request is made from application to insert a record/row/document, then a database will process and respond back the result synchronously. 

This is great but far not enough. The real-world applications often have to deal with "asynchronous process". For example, placing an order means inserting some database records first, then call external service for sending emails, reminders, or tracking order status. Those operations after inserting the database records are "asynchronous":
* There is no builtin/easy way to atomically inserting database records and also call external service
* Communicating with other services often need backoff retry for resiliency (eventual consistency)
* It may need to wait for some duration (like sending reminder often need to use a "durable timer")
* The operations need to be orchestrated with some sequence based on business need

Additionally, those async operations are usually coupling with databases, because databases are usually the "source of truth" for read/write. For example, user may want to update a record if user click the link in a reminder email, or update the record when the order status moved from "shipped" to "delivered".

Today to build an reliable and scalable async process:
* People put queues to represent different steps, and using consumer to executing the steps asynchronously 
* People build their own "durable timer services" to persist a timer, or use cron job to run periodically to hack/work around 
* People use "workflow" services or programming model like "Step Functions/Conductor/iWF" to orchestrate the API for databases/services
* People use database CDC(change data capture) + message queue to build async logic after database changes

Those solutions are complicated:
* Business logic are scattered across different places, hard to maintain
* Have to deal with a lot of low level APIs(like the CDC message schema)
* May require a lot of work to sync/transport data between different services and database


## The new solution: async programming framework as part of a database

What if a database can provide async programming model out of the box?
* Users will not need different dependencies to build applications
* No need to sync/transport data between databases and others

The iWF programming model is a perfect fit for this idea. It could work seamlessly with any database.

### What is iWF programming model
In iWF framework, users will define a "persistence schema" for storing custom data as "data attributes". Then other two basic components of an iWF workflow: "WorkflowState" and "RPC", user will write code to read and write the data. In the python SDK [example](https://github.com/indeedeng/iwf-python-samples/tree/main)(because python is shorter. Java and Golang SDKs are also available in iWF):
```python
class SubmitState(WorkflowState[Form]):
    def execute(self, ctx: WorkflowContext, input: Form, command_results: CommandResults, persistence: Persistence,
                communication: Communication,
                ) -> StateDecision:
        persistence.set_data_attribute(data_attribute_form, input)
        persistence.set_data_attribute(data_attribute_status, "waiting")
        print(f"API to send verification email to {input.email}")
        return StateDecision.single_next_state(VerifyState)

class VerifyState(WorkflowState[None]):
    def wait_until(self, ctx: WorkflowContext, input: T, persistence: Persistence, communication: Communication,
...

    def execute(self, ctx: WorkflowContext, input: T, command_results: CommandResults, persistence: Persistence,
...

class UserSignupWorkflow(ObjectWorkflow):
    def get_workflow_states(self) -> StateSchema:
        return StateSchema.with_starting_state(SubmitState(), VerifyState())

    def get_persistence_schema(self) -> PersistenceSchema:
        return PersistenceSchema.create(
            PersistenceField.data_attribute_def(data_attribute_form, Form),
            PersistenceField.data_attribute_def(data_attribute_status, str),
            PersistenceField.data_attribute_def(data_attribute_verified_source, str),
        )

    def get_communication_schema(self) -> CommunicationSchema:
...

    @rpc()
    def verify(
            self, source: str, persistence: Persistence, communication: Communication
    ) -> str:
        status = persistence.get_data_attribute(data_attribute_status)
        if status == "verified":
            return "already verified"
        persistence.set_data_attribute(data_attribute_status, "verified")
        persistence.set_data_attribute(data_attribute_verified_source, source)
        communication.publish_to_internal_channel(verify_channel)
        return "done"
```

You can read more details in the [iWF wiki](https://github.com/indeedeng/iwf/wiki/Basic-concepts-overview). The iWF programming model is really simple to understand, here is a brief summary:
* WorkflowState is the basic unit of async programming. It contains two methods to implement by user code: "waitUntil" and "execute". 
  * "waitUntil" is invoked by server firstly if implemented, to return some commands for server to wait for. Once commands are completed, 
  * "execute" is invoked to return a StateDecision.
  * The commands can be TimerCommand (as durable timer), or ChannelCommand(wait for some data), or a combination of them.
  * StateDecision will be going to next states, completing/failing workflow, etc. 
* RPC is for external application to interact with the workflow after it started. Also implement by user code, and invoked by server.
* Persistence is the data that can be accessed in the above WorkflowState/RPC programming. 


### Seamless working with the database
Since iWF programming model provide "Persistence", it would be much nicer if the persistence schema of the above workflow can be mapped directly to a database scheme, rather than having it as a separate storage outside of database.

User will define the PersistenceSchema like this with additional information to associate with their database:
```python
class UserSignupWorkflow(ObjectWorkflow):
    def get_workflow_states(self) -> StateSchema:
...

    def get_persistence_schema(self) -> PersistenceSchema:
        return PersistenceSchema.create(
            table_name = "user",
            primary_key = "id", primary_key_type = String, 
            PersistenceField.data_attribute_def(col_name=data_attribute_form, Form),
            PersistenceField.data_attribute_def(col_name=data_attribute_status, str),
            PersistenceField.data_attribute_def(col_name=data_attribute_verified_source, str),
        )
...
```

See "table_name", "primry_key" and "col_name".

These mean that that the same workflow code will be operating directly on the database:
* Each workflow execution will be mapped to a row of table "user" 
* To map to a specific row, the workflowId is the "primary_key" of the table "id"
* Attributes "data_attribute_form", "data_attribute_status" and "data_attribute_verified_source" are mapped to the columns of the table

And the rest of the code is exactly the same:
* Any `persistence.get_data_attribute(...)` is reading from the table row
* Any `persistence.set_data_attribute(...)` is writing into the table row
* The persistence read/write in a WorkflowState/RPC can be atomic if using [locking for persistence policy](https://github.com/indeedeng/iwf/wiki/Persistence#persistence-loading-policy)

## Some difference from iWF
Though the xdb concepts and SDKs will be mostly the same, they will still have some difference for various reasons.

### Concepts
We will change some concepts based on the feedback/learning of people using iWF, and 
based on the fact that xdb will be operating directly on database table which usually represent business "objects". 

* Workflow --> Process
* WorkflowState --> AsyncState
* WorkflowExecution --> ProcessExecution
* ObjectWorkflow --> ObjectProcess (the interface/baseClass in iWF/xdb SDKs)
* InternalChannel --> InternalQueue

### Functionalities to drop
We will drop some functionalities from iWF for now
* Search Attribute: since a table row is mapped directly to a ProcessExecution, users will just use regular database indexes for searching for them. There is no strong need to have search attributes. Though it may come back in the future -- when we need to provide searching based on search engines like ElasticSearch 
* SignalChannel: this is a deprecated concept in iWF. Technically InternalChannel/InternalQueue will do the same thing 

### New functionalities to add 
Something new will/may be added in the future. To keep this proposal simple, they are just briefly described:

* SharedQueue: as opposed to InternalQueue, it's shared across multiple ProcessExecutions 
* Read/write with transaction across multiple tables

Please note that, you don't need to understand those new things for the design. They won't be implemented at the first phase of the project.

Some more details will be provided in the FAQ section.

# Tech Stack and high-level design
This section will describe the high level design of this project. 
It will start from xdb users' point of view -- what is the interaction between xdb applications and xdb service.
And then go to the architecture of xdb service -- how xdb service interact with its dependencies.

Finally we discuss the actual dependencies that this project will start with.

These are the component names that we will be using:

* **xdb worker application**: the implementation of process using the xdb programming models, using xdb SDK
* **external application**: the application that needs to interact with the process: process, stop, waitForCompletion, getResults, invoking RPC etc
* **xdb service**: the service of xdb as an extension of the user database
* **xdb api service**: part of an xdb service: the API service handles synchronous request from external applications
* **xdb async service**: the of an xdb service: the Async service implements the async implementation like invoking AsyncStatewith backoff retry,  durable timers, etc
* **user database**: the user database that xdb will be depending and extending from
* **CDC**: dependency of xdb service. Change data capture of the user database
* **Message Queue**: dependency of xdb service. the message queue that xdb will be used for consuming CDC streams, and implementing backoff retry and durable timers



## Users point of view
As you may have realized, xdb is essentially a "rewrite" of iWF server, while keep the SDKs and protocol between server and SDKs ("xdb-apis" repo is a folk of "iwf-idl" repo. Same for SDKs). 

<img width="668" alt="Screenshot 2023-09-21 at 11 31 29 AM" src="https://github.com/xdblab/xdb/assets/4523955/af51ec8b-cf56-47ca-b70f-ee8ac2ea0c94">

From user's point of view, they will implement the async process as a worker application which exposed a REST API. XDB service will invoke those APIs. XDB service also expose REST APIs to start/stop/etc processes, which is invoked from external applications that need to interact with the process. 

Below is the sequence diagram:

![Screenshot 2023-09-21 at 11 55 58 AM](https://github.com/xdblab/xdb/assets/4523955/af65dcba-a4ad-4247-a607-dc03d21af9f0)

Assuming the process contains a starting AsyncState. So when the process is started, the AsyncState will be executed from xdb service.

The `waitUntil` API will be invoked if implemented to return some commands. After the commands are completed, then the `execute` API is invoked to return a decision. Based on the decision, xdb service will continue on -- e.g. execute next AsyncStates.

## XDB architecture
<img width="1049" alt="Screenshot 2023-09-21 at 11 31 36 AM" src="https://github.com/xdblab/xdb/assets/4523955/77d1e54c-26f4-476e-9724-f87298007fe3">

There two main parts of xdb service: API service and Async service. 

The API service is responsible for the synchronous API requests like start/stop a process, from external applications that need to interact with the process. 

The API service depends on the user database. For example, when starting a process, it will write some records in the user database, to record that a process is started with an AsyncState to execute. 

Then the record of the executing the AsyncState will be delivered to a MessageQueue via CDC. AsyncService will then invoke the worker application's REST APIs(exposed via xdb SDK)

More details to help you understand:
* The user database will have to "install" some xdb table schemas in order to run a xdb service. Like mentioned above, it will need tables for ProcessExecutions, AsyncStateExecutions as "xdb system tables".
* The new xdb system tables will work together with user's other table for their business. XDB will access to both user custom tables for the Persistence API, and the xdb system tables for the rest.
  * For example, when AsyncService invoking an AsyncState's execute API, it need to provide the requested data attributes. AsyncService will then read from user custom tables. When execute API is returned with some decision to update the data attributes, and also moving to next AsyncStates, AsyncService will atomically update the values in user custom tables, and inserting a new record for a new AsyncStateExecution.
  * The new record of AsyncStateExecution will then be delivered to MessageQueue again 
* The AsyncService will need to invoke worker application with backoff retry as defined in the StateOptions of the AsyncState
* The AsyncService will need to process the timer command as a durable timer service. There will be a "TimerTask" xdb system tables that deliver the timer task to AsyncService to process. 

More details will be provided with example in the "Detailed Design" section.

## Dependencies to choose
The end of of this xdb project is to support all the major database products as long as it satisfy the requirements:
* Has transaction or conditional write for writing multiple records in multiple tables atomically
* Has change data capture(CDC) support 

As the initial phase of the project, MySQL and Postgres will be implemented first with making sure any other databases can be supported easily .

Apache Pulsar will be chosen as the MessageQueue for the initial phase of the project. Technically, some other message queues can be used as long as it satisfy the requirements:
* Has backoff retry & DLQ on consuming
* Has consumer group for using different cursors on consuming by different consumers 
* Has delayed message deliver for building durable timers

For example, SQS + SNS could work as well. Where the visibility timeout can be used for backoff retry + durable timers(need to workaround the 12 hours limit), and SNS can be used for implementing different consumer groups.

One reason of Apache Pulsar is that not only it provides all above required features, but also it has abstraction of CDC out of the box, called "Pulsar IO". 
* [Pulsar IO connector](https://pulsar.apache.org/docs/next/io-cdc/)
* [Pulsar Debezium source connector](https://pulsar.apache.org/docs/next/io-cdc-debezium/)

# Detailed design
This sections will provide a lot more details of how to implement the xdb service, with an example to walk through how each components work together. 

Note these are just for design discussion purposes. Just like any system designs, there could be some modification/difference in the actual implementation.

## Client APIs for external applications
For iWF, a "workflowId" is needed when starting a workflow. And the same workflowId can be reused to start different WorkflowExecutions. It's called "[IdReusePolicy](https://github.com/indeedeng/iwf/wiki/WorkflowOptions#idreusepolicy-for-workflowid)". A "RunId" is returned from server to identify a WorkflowExecution. 

This "workflowId" and IdReusePolicy is very powerful/useful. WorkflowId can be used directly to represent business identifier. For example, "user-signup-userId123" can be the workflowId for "userId123". When the workflow execution failed for any reasons, another workflow execution can be started to reuse the workflowId.

Similarly in XDB, a "ProcessId" is needed to start a ProcessExecution. To reuse the same ProcessId, a ProcessExecutionId will be returned.

In addition, because the persistence of a ProcessExecution is mapped to a table row, it needs additional info like tableName, primary_key_value. primary_key_value is needed so that xdb service can know which row of the table to load as the persistence.

The code to start a process will be like below
```python
client.start_object_process("user-signup-process-userId123", UserSignupProcess, "userId123", input, ProcessStartOptions)

```

## xdb system tables
As mentioned above, to extend the user database, some system tables are needed to implement the programming model.

Below are the system tables that will be required:

#### xdb_sys_process_execution 

| Column | Type| Description                                                                                                                                       | 
|:---------------|:----|:----| 
|     id(PK)| string      | the process execution id  |
|     process_id   | string| the process id  |
|     is_current  |bool    | the process id   |
| status| string| running/timeout/completed/failed|
| start_time| datetime| the start time|
| timeout_seconds| int| the timeout|
| info| blob| store additional static info like processType, workerUrl, tableName and primary_key value, use blob for extension|

Secondary indexes:
* (process_id, is_current)

Because of "IdReusePolicy" of ProcessId, "is_current" is needed to know which is the latest/current execution for the same ProcessId.


#### xdb_sys_async_state_execution 

| Column | Type| Description                                                                                                                                       | 
|:---------------|:----|:----| 
|     process_execution_id(PK)| string      | the process execution id  |
|     async_state_id(PK) | string      | the state id  |
|     state_execution_number(PK)| int      | the number to indicate this is Xth execution of the async_state_id  |
| status| string| running/completed/timeout/fail|
| input| blob| input of the state execution|
| info | blob| static info includes StateOptions|
| wait_until_status| string| skipped(if waitUntil API is skipped), running, waiting_commands_completed, completed|
| wait_until_commands| blob| the command details that will be waiting for|
| execute_status| string| not_started, running, completed|
| last_state_api_invoked_time| datetime| last time that invoking the state APIs(waitUntil/execute) for backoff retry|

The primary key is composed by three columns: process_execution_id, async_state_id and state_execution_number. They together uniquely identify a state execution. 

This is a critical table that CDC/MessageQueue/AsyncService will be using. 

When a new record is inserted, CDC/MessageQueue will deliver it to AsyncService, which will then start invoking the State APIs for user worker applications. 

#### xdb_sys_timer_tasks
| Column | Type| Description                                                                                                                                       | 
|:---------------|:----|:----| 
|     id(PK)| string      | the timer id  |
| firing_time|datetime| the firing time|
| info| blob| additional info for future, like debugging|

This is a critical table that CDC/MessageQueue/AsyncService will be using. 

When a new record is inserted, CDC/MessageQueue will deliver it to AsyncService, which will start a "delayed message" for durable timer. When the timer fire, the AsyncService will invoke the API service for processing the timer firing event. 

The "wait_until_commands" in "xdb_sys_async_state_execution" will be referring to this table if there is a "TimerCommand". This means that when "waitUntil" API returns a timerCommand, API service will update the "xdb_sys_async_state_execution" and also inserting a new record for this xdb_sys_timer_tasks.

Similarly, to implement the process timeout for the whole process execution, API service will also insert a new timer record when inserting a "xdb_sys_process_execution". 

#### xdb_sys_internal_queue
| Column | Type| Description                                                                                                                                       | 
|:---------------|:----|:----| 
|     process_execution_id(PK)| string      | the process execution id  |
|     queue_name(PK)| string| the name of the queue|
|     sequence_id(PK)| int| the auto increment id for FIFO sequence of the queue|
|     message_id| string| an id for deduping messages received from external applications|
|     message| blob| the value of the message|

Secondary unique index:
* (process_execution_id, queue_name, message_id)

This table represents the InternalQueue, which stores the messages for the queue.
API service will write messages into this table, and also checking if the process_execution has met the required InternalQueueCommands.

# Background 
TODO 
# FAQ
TODO 
#### What will be more "extension" in the future
#### How to support multiple tables of a single process 
#### How to support additional read using options
#### How to support additional write using API
#### How to support shared queue