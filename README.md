# IKP - Project 4

## Load Balancing: Priorities and Worker Failure

University project for the Industrial Communication Protocols (IKP) course at the Faculty of Technical Sciences, academic year 2026/2027.

## Overview

The project implements a distributed system for scheduling and processing requests from an electrical power network. It consists of three process types: User (UR), Load Balancer (LB) and Worker (WR). Processes communicate using TCP sockets and WinSock2.

## Technologies

- C++ and Visual Studio
- WinSock2 (TCP/IP)
- Windows threads, critical sections, semaphores, SRW locks and events
- Custom queues and hash maps without STL containers
- Git and GitHub
- Windows Performance Monitor, UMDH and GFlags

## Project structure

| Component | Description |
|---|---|
| Common | Shared data structures, models, protocol, networking and synchronization |
| LoadBalancer | Request admission, scheduling, dispatch, response delivery and worker recovery |
| User | Client application for submitting requests and receiving responses |
| Worker | Request processing and heartbeat communication |
| Tests | Automated unit, integration, stress and resource management tests |
| docs | Testing report and measurement logs |

## Implemented features

- TCP communication on port 5059.
- HIGH, MEDIUM and LOW priority queues with FIFO ordering and hierarchical 5:1 scheduling.
- Concurrent request processing with free worker selection.
- Binary communication protocol and custom data structures.
- Heartbeat interval of 1000 ms and timeout of 3000 ms.
- Recovery of unfinished requests at the front of their priority queue.
- Worker session and assignment attempt identification, stale result rejection and duplicate response prevention.
- Worker disconnection and reconnection handling.
- Coordinated graceful shutdown and resource cleanup.
- Priority waiting time and throughput measurements.

## Build instructions

Requirements: Windows, Visual Studio with the Desktop Development with C++ workload, Windows SDK and Git.

1. Open `IKP_Projekat4/IKP_Projekat4.sln` in Visual Studio.
2. Select `Debug` and `x64`.
3. Select **Build > Rebuild Solution**.

Executables are generated in `IKP_Projekat4/x64/Debug/`.

## Running the system

Open PowerShell in the executable directory. Start the Load Balancer:

```powershell
.\LoadBalancer.exe
```

Start five workers in a separate PowerShell window in the same directory:

```powershell
1..5 | ForEach-Object {
    Start-Process -FilePath ".\Worker.exe" -ArgumentList "$_"
}
```

Submit requests using the supported priorities:

```powershell
.\User.exe high
.\User.exe medium
.\User.exe low
```

The Load Balancer displays runtime statistics, including worker connections, assignments, responses, heartbeat activity and queue sizes. Press Ctrl+C in the Load Balancer console to initiate coordinated shutdown.

## Automated testing

Run the complete automated test suite:

```powershell
.\IKP.exe
```

Run 30 repetitions of the stress suite without worker failure:

```powershell
.\IKP.exe stress1
```

Run 10 repetitions of the stress suite with simulated heartbeat failure:

```powershell
.\IKP.exe stress2
```

Run the interactive UMDH workload:

```powershell
.\IKP.exe umdh
```

UMDH measurements require separately configured Windows debugging tools, stack trace collection and symbol paths. The interactive mode provides snapshot checkpoints; it does not collect UMDH snapshots itself.

## Stress testing results

| Metric | Stress Test 1 | Stress Test 2 |
|---|---:|---:|
| Initial workers | 5 | 5 |
| Requests per large workload | 10000 | 10000 |
| Successful repetitions | 30/30 | 10/10 |
| Total large-workload requests | 300000 | 100000 |
| Missing responses | 0 | 0 |
| Duplicate responses | 0 | 0 |
| Invalid responses | 0 | 0 |
| Recovered requests | 0 | 10 |

Each large workload contains 5000 HIGH, 3000 MEDIUM and 2000 LOW priority requests. An additional 3000 requests were processed in smaller stress workloads. Hierarchical priority scheduling and FIFO ordering were verified in the first stress suite.

## Worker failure and recovery

The automated failure stress test simulates heartbeat loss while a worker has an assigned request. The affected request is recovered at the front of its priority queue and reassigned to a healthy worker.

Separate-process testing verified forced termination of an idle worker, continued processing with four workers, reconnection using the same worker identifier, processing after reconnection and coordinated shutdown. All 27 requests submitted during the standalone process test were successfully processed.

## Performance and resource analysis

Windows Performance Monitor measured CPU utilization, Private Bytes, Working Set, network activity, TCP segments per second, thread count, context switches per second and handle count. Stress measurements were collected with the integrated test executable; system-wide network counters are not exclusive to project traffic.

UMDH was used to compare heap allocations across repeated workloads. No evidence of progressive project-related memory or handle leaks was identified within the tested scenarios. This does not guarantee leak-free operation under every possible workload.

## Documentation

- [Final testing report (PDF)](docs/IKP_Projekat4_Izvestaj_o_testiranju.pdf)
- [Stress testing and measurement logs](docs/Stress%20Testovi/)

The report contains the methodology, measured results, performance charts, resource analysis and test limitations.

## Known limitations

- The request registry retains completed request records until shutdown and has a capacity of 20000 records.
- The system targets the specified laboratory workload rather than unlimited continuous operation.
- Request reassignment prevents duplicate accepted results but does not guarantee exactly-once execution of arbitrary operations with external side effects.
- Busy-worker recovery was tested using simulated heartbeat loss; actual process termination was tested with an idle worker.

## Potential improvements

- Periodic cleanup of completed request records and support for continuous workloads.
- Configurable server addresses and runtime parameters.
- Automatic worker reconnection and persistent request storage.
- Extended testing under multiple simultaneous worker failures and forced termination of a busy standalone worker.

## Project status

**Implementation and planned testing completed.**

The integrated implementation successfully passed unit tests, integration tests, repeated stress tests and standalone process verification. Performance and resource analysis was completed for the documented scenarios.
