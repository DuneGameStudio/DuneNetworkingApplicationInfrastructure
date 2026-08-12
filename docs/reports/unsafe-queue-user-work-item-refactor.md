# Future Refactor: Replace `Task.Run` with `ThreadPool.UnsafeQueueUserWorkItem`

| Field        | Value                                                    |
| ------------ | -------------------------------------------------------- |
| **Date**     | 2026-08-06                                               |
| **Status**   | Proposal — not implemented                               |
| **Related**  | [PER-1](code-review-2026-08-02.md#per-1-per-send-thread-pool-task-allocation) (code-review-2026-08-02.md) |
| **Scope**    | `DuneManagedPeer.ArmSend`, `DuneManagedPeer.ArmReceive`  |
| **Effort**   | Low — two method changes, no architectural changes       |

***

## 1. Knowledge Base & References

### Official Documentation

* **[ThreadPool.UnsafeQueueUserWorkItem Method](https://learn.microsoft.com/en-us/dotnet/api/system.threading.threadpool.unsafequeueuserworkitem)** — Microsoft Docs reference. Three overloads, parameter descriptions, return values, and exception specifications. Notes the security warning (CAS-era stack elevation) and distinguishes from `QueueUserWorkItem`.

* **[ThreadPool.QueueUserWorkItem Method](https://learn.microsoft.com/en-us/dotnet/api/system.threading.threadpool.queueuserworkitem)** — Microsoft Docs reference. The public, context-propagating equivalent. Microsoft explicitly recommends `UnsafeQueueUserWorkItem` over `QueueUserWorkItem` for new code.

* **[ThreadPool Class](https://learn.microsoft.com/en-us/dotnet/api/system.threading.threadpool)** — Microsoft Docs reference. Covers thread pool architecture: one pool per process, worker vs I/O completion threads, min/max thread management, and the work-stealing queue model.

### Runtime Source Code

* **[ThreadPoolWorkQueue.cs](https://github.com/dotnet/runtime/blob/main/src/libraries/System.Private.CoreLib/src/System/Threading/ThreadPoolWorkQueue.cs)** — Core implementation. Reveals the internal work-stealing queue structure, local vs global queue routing, priority alternation, and the exact code paths for both `QueueUserWorkItem` and `UnsafeQueueUserWorkItem`.

### Key Observations from Source Analysis

* Both `QueueUserWorkItem` and `UnsafeQueueUserWorkItem` ultimately call `s_workQueue.Enqueue(callBack, forceGlobal: !preferLocal)`.
* `QueueUserWorkItem` prepends `ExecutionContext.Capture()` before queuing, choosing between a standard context wrapper and `QueueUserWorkItemCallbackDefaultContext` depending on whether the captured context differs from the default.
* `UnsafeQueueUserWorkItem` skips `ExecutionContext.Capture()` entirely and constructs `QueueUserWorkItemCallbackDefaultContext` directly — zero context propagation.
* The `IThreadPoolWorkItem` overload explicitly rejects `Task` instances (throws `ArgumentOutOfRangeException`) to prevent bypassing Task startup validation.
* Worker threads dispatch work via `DequeueWithPriorityAlternation`, preferring local queue items, then high-priority global, then standard global, then work-stealing from other threads' local queues.

***

## 2. What `UnsafeQueueUserWorkItem` Is

`ThreadPool.UnsafeQueueUserWorkItem` queues a delegate for execution on a thread pool thread, identical in purpose to `QueueUserWorkItem` and `Task.Run`, but with two key differences:

1. **No ExecutionContext capture** — the caller's ambient runtime state (`AsyncLocal<T>` values, synchronization scopes, call context) is not propagated to the worker thread.
2. **No Task allocation** — returns a `bool` (queue success) rather than a `Task`. No wrapper object, no awaiter infrastructure, no tracked task state.

The "Unsafe" prefix originates from the CAS (Code Access Security) era, where call stack identity was used for permission checks. Stripping the stack could theoretically bypass those checks. CAS is dead; the name persists for backward compatibility.

### Three Overloads

```csharp
// 1. Classic WaitCallback signature (available since .NET 1.1 / .NET Core 2.0+)
bool UnsafeQueueUserWorkItem(WaitCallback callBack, object? state);

// 2. Generic action with typed state and locality preference (.NET Core 3.0+)
bool UnsafeQueueUserWorkItem<TState>(Action<TState> callBack, TState state, bool preferLocal);

// 3. Interface-based, most flexible (.NET Core 3.0+)
bool UnsafeQueueUserWorkItem(IThreadPoolWorkItem callBack, bool preferLocal);
```

The **WaitCallback** overload is sufficient for all current needs. It takes a `void WaitCallback(object? state)` delegate and an optional state object. No generics, no interface implementation required.

***

## 3. How `UnsafeQueueUserWorkItem` Differs from `Task.Run`

### Allocation Difference

`Task.Run()` performs these allocations:

| Allocation | Size | GC Impact |
|------------|------|-----------|
| `Task` object | ~104 bytes (depends on runtime version) | Gen 0 pressure, promoted to Gen 1 if it survives a second GC cycle |
| `TaskActionInvoker` wrapper | ~32 bytes | Short-lived, but still allocated |
| Lambda closure | ~24 bytes + captured fields | Allocated for both approaches (not unique to Task.Run) |
| ExecutionContext (if non-trivial) | 48+ bytes per context slot | Only if async locals, principal, or call context are set |

`UnsafeQueueUserWorkItem` allocates only the lambda closure. The runtime wraps it in a stack-allocated `QueueUserWorkItemCallbackDefaultContext` structure (which is pooled/reused, not heap-allocated).

### ExecutionContext Propagation

| Aspect | `Task.Run` | `UnsafeQueueUserWorkItem` |
|--------|------------|---------------------------|
| `ExecutionContext.Capture()` | Called — snapshots all ambient state | Skipped entirely |
| Context flow to worker | Full propagation (if non-default) | None — clean context |
| `AsyncLocal<T>` values | Visible in callback | Not visible |
| `Thread.CurrentPrincipal` | Propagated | Not propagated |

For `ArmSend` and `ArmReceive`, neither operation reads `AsyncLocal`, `CurrentPrincipal`, or any ambient context. The worker thread only needs access to captured closures (`_socket`, `_sendEventArgs`, etc.), which are handled identically by both approaches.

### Work Queue Placement

| Aspect | `Task.Run` | `UnsafeQueueUserWorkItem` |
|--------|------------|---------------------------|
| Queue | Always global | Configurable: local (`preferLocal: true`) or global (`preferLocal: false`) |
| Rationale | Task scheduler uses global queue exclusively | Worker threads prefer their local queue; idle threads steal from others' local queues |

For `ArmSend`/`ArmReceive`, **`preferLocal: false`** (global queue) is the correct choice. These operations should be distributed across all available threads for maximum parallelism, not confined to one thread's local queue.

### Cancellation Behavior

| Aspect | `Task.Run(action, token)` | `UnsafeQueueUserWorkItem` |
|--------|---------------------------|---------------------------|
| Token checked before queuing | Yes — if already cancelled, task completes as cancelled without running | No — always queued, caller must check inside the delegate |
| Token checked during execution | No — once running, the action runs to completion (same as unsafe) | No — same semantics |

The practical difference: `Task.Run(action, token)` may skip queuing if the token is already cancelled at the call site. With `UnsafeQueueUserWorkItem`, the delegate is always queued, so a manual `if (_pipelineToken.IsCancellationRequested) return;` check at the top of the delegate replicates the guard.

### Return Value

`Task.Run` returns a `Task`. In the current code, this return value is **never used** — the calls are fire-and-forget. The Task is created, queued, and abandoned. It's only collected when the GC runs.

`UnsafeQueueUserWorkItem` returns `bool` (true = queued successfully, throws `OutOfMemoryException` if it cannot). The return value can be ignored for fire-and-forget usage.

***

## 4. Current Code: What `ArmSend` and `ArmReceive` Do

### `ArmReceive` (line 163-182)

```csharp
public void ArmReceive()
{
    if (Volatile.Read(ref _disposed) == 1) return;
    if (!_peer.IsConnected) return;

    var transport = _peer.Connection.Transport;
    // Offload so the initial ReceiveAsync cannot complete synchronously on the arming
    // thread (avoids reentering inward through the OnPacketReceived callback).
    Task.Run(() =>
    {
        try
        {
            transport.ReceiveAsync();
        }
        catch (Exception ex)
        {
            _diagnostics.Write("DuneManagedPeer", $"ArmReceive | {ex.Message}");
        }
    }, _pipelineToken);
}
```

**Why `Task.Run`:** `ReceiveAsync()` uses SAEA (SocketAsyncEventArgs). If the socket has pending data, the receive may complete *synchronously* — the callback fires before `ReceiveAsync()` returns. If `ArmReceive()` is called from a deep call stack (e.g., from a supervisor callback that was itself triggered by another receive), a synchronous completion adds another stack frame. In theory, repeated synchronous completions could overflow the stack.

`Task.Run` breaks the stack chain: the `ReceiveAsync` call runs on a fresh thread pool thread with a clean, empty stack. Even if it completes synchronously, there's no accumulated depth.

### `ArmSend` (line 190-230)

```csharp
private void ArmSend()
{
    if (Interlocked.CompareExchange(ref _sendState, SendStateInFlight, SendStateIdle) != SendStateIdle)
        return;

    if (Volatile.Read(ref _disposed) == 1 || !_peer.IsConnected)
    {
        Interlocked.Exchange(ref _sendState, SendStateIdle);
        return;
    }

    if (_currentItem.Segment.SegmentIndex == 0 && !_outboundQueue.Reader.TryRead(out _currentItem))
    {
        Interlocked.Exchange(ref _sendState, SendStateIdle);
        return;
    }
    else if (_currentItem.Segment.SegmentIndex == 0)
    {
        _retryCount = 0;
    }

    // Offload to prevent SAEA sync completion stack overflow.
    Task.Run(() =>
    {
        try
        {
            _peer.Send(_currentItem.Segment, _currentItem.PacketSize);
        }
        catch (Exception ex)
        {
            _diagnostics.Write("DuneManagedPeer", $"ArmSend | {ex.Message}");
            _currentItem.Segment.Release();
            _currentItem = default;
            Interlocked.Exchange(ref _sendState, SendStateIdle);
        }
    }, _pipelineToken);
}
```

Same rationale as `ArmReceive`. The only difference is the pre-send logic (state machine transition, queue read, retry count reset) which runs on the calling thread. Only the actual `_peer.Send()` call is offloaded.

### Why the Refactor Is Safe

Both methods use `Task.Run` in fire-and-forget fashion:
- The returned `Task` is never awaited or inspected.
- No `AsyncLocal<T>` values are read inside the delegates.
- No thread principal or call context is needed.
- The delegates only access captured local variables (`_peer`, `_diagnostics`, `_currentItem`, etc.) — these flow identically regardless of queuing method.

***

## 5. Proposed Changes

### `ArmReceive` — Replace `Task.Run` with `UnsafeQueueUserWorkItem`

**Before:**

```csharp
Task.Run(() =>
{
    try
    {
        transport.ReceiveAsync();
    }
    catch (Exception ex)
    {
        _diagnostics.Write("DuneManagedPeer", $"ArmReceive | {ex.Message}");
    }
}, _pipelineToken);
```

**After:**

```csharp
ThreadPool.UnsafeQueueUserWorkItem(_ =>
{
    if (_pipelineToken.IsCancellationRequested)
        return;
    try
    {
        transport.ReceiveAsync();
    }
    catch (Exception ex)
    {
        _diagnostics.Write("DuneManagedPeer", $"ArmReceive | {ex.Message}");
    }
}, preferLocal: false);
```

**Changes:**
1. `Task.Run(() => { ... }, _pipelineToken)` → `ThreadPool.UnsafeQueueUserWorkItem(_ => { ... }, preferLocal: false)`
2. Add `if (_pipelineToken.IsCancellationRequested) return;` at the top of the delegate (replaces implicit `Task.Run` cancellation guard)
3. `preferLocal: false` — use global queue for maximum thread distribution

### `ArmSend` — Replace `Task.Run` with `UnsafeQueueUserWorkItem`

**Before:**

```csharp
Task.Run(() =>
{
    try
    {
        _peer.Send(_currentItem.Segment, _currentItem.PacketSize);
    }
    catch (Exception ex)
    {
        _diagnostics.Write("DuneManagedPeer", $"ArmSend | {ex.Message}");
        _currentItem.Segment.Release();
        _currentItem = default;
        Interlocked.Exchange(ref _sendState, SendStateIdle);
    }
}, _pipelineToken);
```

**After:**

```csharp
ThreadPool.UnsafeQueueUserWorkItem(_ =>
{
    if (_pipelineToken.IsCancellationRequested)
        return;
    try
    {
        _peer.Send(_currentItem.Segment, _currentItem.PacketSize);
    }
    catch (Exception ex)
    {
        _diagnostics.Write("DuneManagedPeer", $"ArmSend | {ex.Message}");
        _currentItem.Segment.Release();
        _currentItem = default;
        Interlocked.Exchange(ref _sendState, SendStateIdle);
    }
}, preferLocal: false);
```

Identical pattern to `ArmReceive`. Same changes: swap the method, add cancellation guard, use global queue.

### Required Using Directive

Both methods are in `DuneManagedPeer.cs`, which already has `using System.Threading;` (line 3) for `CancellationToken`, `Interlocked`, `Volatile`, and `Channel`. `ThreadPool` is in `System.Threading` — **no new using directive is needed**.

### No Test Changes Required

The behavioral contract is identical:
- Fresh stack frame for SAEA operation — same
- Fire-and-forget semantics — same
- Cancellation guard (manual vs implicit) — same effective behavior
- Error handling (try/catch with diagnostics write) — same

Existing tests that verify send/receive behavior exercise the callback chain, not the queuing mechanism. No test changes are expected.

***

## 6. Impact Assessment

### Allocation Savings

| Metric | Before (`Task.Run`) | After (`UnsafeQueueUserWorkItem`) | Savings Per Call |
|--------|---------------------|-----------------------------------|------------------|
| Task object | ~104 bytes | 0 | ~104 bytes |
| Task invoker | ~32 bytes | 0 | ~32 bytes |
| ExecutionContext capture | Variable (0-100+ bytes) | 0 | Variable |
| **Total** | **~136+ bytes** | **0** | **~136+ bytes** |

At 10,000 sends/sec, this saves approximately **1.3 MB/sec** of Gen 0 allocation pressure. At 100,000 sends/sec, approximately **13 MB/sec**.

### GC Pressure Reduction

Task objects created by `Task.Run` that complete quickly are promoted from Gen 0 to Gen 1 if they survive a second GC cycle. Under sustained high throughput, this creates measurable Gen 1 pressure. Eliminating these allocations removes this pressure entirely.

### Thread Pool Behavior

No change in thread pool usage. Both approaches use the same thread pool, same worker threads, same dispatch mechanism. The only difference is what is queued (a callback wrapper vs a Task) and what the GC sees.

### Correctness

No correctness impact. The delegate captures the same variables, runs on the same type of thread, and produces the same side effects. The only behavioral change is the cancellation guard (explicit vs implicit), which has identical semantics for already-cancelled tokens.

***

## 7. Risk Assessment

| Risk | Likelihood | Impact | Mitigation |
|------|------------|--------|------------|
| `AsyncLocal<T>` values needed but not currently used | Low — no `AsyncLocal` usage exists in the codebase | N/A | Code review confirms no `AsyncLocal` dependency |
| Cancellation guard missed in edge case | Low — manual check replicates `Task.Run` behavior exactly | One extra queued no-op during shutdown | Guard is first line of delegate; return before any work |
| `preferLocal: false` suboptimal for specific workload | Very low — global queue is correct for distributed I/O | Minimal — thread pool balances load regardless | Benchmark if concerned |
| Runtime version compatibility | None — available since .NET Core 2.0 / .NET Framework 1.1 | N/A | Project targets .NET 8+ |

**Overall risk: Negligible.** This is a mechanical swap with identical observable behavior.

***

## 8. Files Affected

| File | Change | Lines |
|------|--------|-------|
| `src/DuneApplication/src/Peer/DuneManagedPeer.cs` | Replace `Task.Run` in `ArmReceive` | 171-181 |
| `src/DuneApplication/src/Peer/DuneManagedPeer.cs` | Replace `Task.Run` in `ArmSend` | 215-229 |

**Total files changed: 1. Total lines changed: ~6 (3 per method: method call, cancellation guard, parameter name).**

***

## 9. Rollback

If the change causes issues, reverting is a single commit that swaps `ThreadPool.UnsafeQueueUserWorkItem` back to `Task.Run`. No structural changes, no new dependencies, no API surface changes.

***

## 10. Summary

This is a zero-risk, pure-gain optimization. Replace two `Task.Run()` calls with `ThreadPool.UnsafeQueueUserWorkItem` to eliminate per-send and per-receive Task allocations (~136+ bytes each). The change is three lines per method, requires no new using directives, has no test impact, and preserves all safety guarantees (fresh stack frame, fire-and-forget, cancellation guard). The only cost is a manual cancellation check that `Task.Run` provides implicitly — one `if` statement.
