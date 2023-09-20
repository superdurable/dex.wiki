# Overview
This docs will describe the overall design of the xdb project. It will starts with the goal of the project, 
and then the technologies that it will be building on top of as tech stack. Then it will go to the high level 
design of how all the components work together. Finally it comes with a background section, and a FAQ section. 

# Goal

## What is XDB
XDB is not a new database. It's "eXtending a database with a new async programming model".

This new "async programming model" will extend a database to a "unified + seamless solution" 
for building complicated business applications. Nothing will be dropped from the database that it extended from. It just a huge supplement /addon to the database -- from providing only synchronous API to provide both synchronous and asynchronous programming experience. 

With xdb, users will not need to depend/learn many technologies -- the development/maintenance/operation will be significantly simplified. 

## Start with the problem
In our current industry, there are already many excellent database products -- from SQL to NoSQL, and to even "NewSQL". They all 
provide "synchronous" APIs for applications -- in a request->response synchronous manner. For example, a request is made to insert a record/row/document or update it, the database will process and respond back the result synchronously. 

This is great but far not enough. Our real-world applications often have to deal with "asynchronous process". For example, placing an order means updating the some database records, then update external service for sending emails, reminders, or tracking order status. Those operations  outside of updating the DB records are "asynchronous" because:
* Communicating with other services often need backoff retry for resiliency (eventual consistency)
* It may need to wait for some duration (like sending reminder often need to use a "durable timer")
* The operations need to be orchestrated with some sequence based on business need

Also very importantly, those async operations will be coupling with databases as databases are usually "source of truth". For example, we may want to update a record if user click the link in a reminder email, or update the record when the order status moved from "shipped" to "delivered".

As a result today, it's complicated to build a scalable/resilient business application using distributed system:
* People put queues to represent different steps, and using consumer to executing the steps asynchronously 
* People build their own "durable timer services" to persist a timer, or use cron job to run periodically to hack/work around 
* To avoid the code to be scattered, some use "workflow" services or programming model like "Step Functions/Conductor/iWF" to orchestrate the API -- but as a result, have to deal with transporting data back and forth with databases. 


## The new async programming model that is unified with databases
The "iWF async programming model" could work seamlessly with any database, to be the same thing to users. 

## Some renamings from iWF

* Workflow --> Process
* WorkflowState --> AsyncState
* ObjectWorkflow --> ObjectProcess (the interface/base class of iWF/xdb SDKs)

# Tech Stack and high-level design

# More detailed design with example

# Background 

# FAQ
## What will be more "extension" in the future