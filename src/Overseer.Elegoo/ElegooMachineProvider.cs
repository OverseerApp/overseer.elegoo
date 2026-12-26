using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Timers;
using Overseer.Elegoo.Models;
using Overseer.Server.Integration;
using Overseer.Server.Integration.Machines;
using Timer = System.Timers.Timer;

namespace Overseer.Elegoo;

/// <summary>
/// Talks to the Elegoo Centauri websocket protocol and reports printer status.
///
/// One instance per configured machine. All timers and sockets are torn down by
/// <see cref="StopAsync"/>, and no exception is allowed to escape into the host.
/// </summary>
public sealed class ElegooMachineProvider(IPluginLogger log, TimeSpan? keepAliveInterval = null) : IMachineProvider
{
  readonly IPluginLogger _log = log;

  const int PingCommand = 0;
  const int PauseCommand = 129;
  const int ResumeCommand = 131;
  const int CancelCommand = 130;
  const int EnableCameraCommand = 386;

  // How often the keepalive is sent while connected. Long enough that it is not noticeable traffic,
  // short enough that an idle websocket is not reaped by the printer or an intermediary. The optional
  // constructor override exists so a test can shorten the wait.
  readonly TimeSpan _keepAliveInterval = keepAliveInterval ?? TimeSpan.FromSeconds(30);

  ElegooMachine? _machine;
  Timer? _timer;
  ClientWebSocket? _webSocket;
  CancellationTokenSource? _cancellationTokenSource;
  Task _connectionTask = Task.CompletedTask;

  // ClientWebSocket allows only one outstanding SendAsync. The keepalive runs alongside control
  // commands and the connect handshake, so every send goes through this gate.
  readonly SemaphoreSlim _sendGate = new(1, 1);

  // Guards _connectionTask and the "a loop is already running" flag so a reconnect launched from the
  // timer cannot overwrite the task StopAsync needs to await.
  readonly object _connectionLock = new();
  bool _connectionRunning;
  IMachineStatusSink? _sink;

  // Owns deduplication, delivery order, and retry. Publishing straight to the sink from the receive
  // loop, the timer, and the disconnect path could not be made safe: a publication suspended on the sink
  // resumed after PublishOfflineAsync and left the host showing a disconnected printer as online.
  MachineStatusPublisher? _publisher;

  // Cancelled by StopAsync only. Deliberately separate from the connection token, which is cancelled on
  // every disconnect: publications need a token that shutdown honours, or a sink applying backpressure
  // would keep Connect, StopAsync, and every restart waiting.
  CancellationTokenSource? _lifetimeCts;
  CancellationToken LifetimeToken => _lifetimeCts?.Token ?? CancellationToken.None;

  readonly SemaphoreSlim _connectionSemaphore = new(1, 1);
  bool _stopped = true;

  public string MachineType => "Elegoo";

  public ValueTask PauseJobAsync(CancellationToken cancellationToken = default) => new(SendControlCommand(PauseCommand, cancellationToken));

  public ValueTask ResumeJobAsync(CancellationToken cancellationToken = default) => new(SendControlCommand(ResumeCommand, cancellationToken));

  public ValueTask CancelJobAsync(CancellationToken cancellationToken = default) => new(SendControlCommand(CancelCommand, cancellationToken));

  public async ValueTask StartAsync(Machine machine, int intervalMs, IMachineStatusSink sink, CancellationToken cancellationToken = default)
  {
    ArgumentNullException.ThrowIfNull(machine);
    ArgumentNullException.ThrowIfNull(sink);

    await StopAsync(cancellationToken);
    cancellationToken.ThrowIfCancellationRequested();

    _machine = machine as ElegooMachine ?? new ElegooMachine(machine);
    _sink = sink;

    _lifetimeCts?.Cancel();
    _lifetimeCts?.Dispose();
    _lifetimeCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

    // Fresh publisher per session so a restart does not suppress its first status as a duplicate of the
    // previous session's last one. The lazy selector drops a publication racing teardown, but on its own
    // it cannot retire this publisher: StartAsync overwrites _sink and clears _stopped, so a callback
    // dispatched before StopAsync would resolve the *new* session's sink and deliver stale state into a
    // live machine. The session token makes this publisher permanently dead once its session is cancelled.
    var publisher = new MachineStatusPublisher(() => _stopped ? null : _sink, LifetimeToken, machine.Id, _log);
    _publisher = publisher;

    StopTimer();
    _timer = new Timer(intervalMs) { AutoReset = true };
    // Bind the tick to this session's publisher rather than letting it read the field when it runs: a
    // tick already in flight when StopAsync returns would otherwise act on the replacement session.
    _timer.Elapsed += (_, _) => OnTimerElapsed(publisher);
    _timer.Start();

    _stopped = false;
    StartConnection(publisher);
  }

  // Launches a connection loop and records it, so StopAsync can await whichever loop is currently
  // active rather than only the one started by StartAsync.
  void StartConnection(MachineStatusPublisher publisher)
  {
    lock (_connectionLock)
    {
      if (_connectionRunning)
        return;

      _connectionRunning = true;
      _connectionTask = ConnectionAsync(publisher);
    }
  }

  async Task ConnectionAsync(MachineStatusPublisher publisher)
  {
    try
    {
      await Connect(publisher);
    }
    finally
    {
      lock (_connectionLock)
      {
        _connectionRunning = false;
      }
    }
  }

  public async ValueTask StopAsync(CancellationToken cancellationToken = default)
  {
    if (_stopped)
      return;

    _stopped = true;
    StopTimer();

    // Attempt the close handshake before cancelling: cancelling an in-flight receive aborts the whole
    // socket, after which a graceful close is impossible. Bounded so an unresponsive printer cannot
    // stall a monitoring restart, and a failure is not actionable during shutdown.
    if (_webSocket is { State: WebSocketState.Open or WebSocketState.CloseReceived })
    {
      try
      {
        // CloseAsync is a send, and ClientWebSocket allows only one outstanding send, so it shares
        // the gate the keepalive and control commands use.
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await _sendGate.WaitAsync(timeout.Token);
        try
        {
          await _webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "Stopping", timeout.Token);
        }
        finally
        {
          _sendGate.Release();
        }
      }
      catch (Exception ex)
      {
        _log.Debug($"Elegoo WebSocket did not close gracefully: {ex.Message}");
      }
    }

    // Cancel both tokens before awaiting the loop: the connection token ends the receive loop, and the
    // lifetime token releases any publication the loop is suspended on. Without the latter, a sink
    // applying backpressure would keep StopAsync waiting forever.
    _lifetimeCts?.Cancel();
    _cancellationTokenSource?.Cancel();

    // Await the connection/receive loop before releasing its resources. Otherwise a publication still
    // suspended on the sink survives shutdown, keeps the connection semaphore held, and blocks the
    // next start from reconnecting.
    Task connectionTask;
    lock (_connectionLock)
    {
      connectionTask = _connectionTask;
    }

    try
    {
      await connectionTask;
    }
    catch (OperationCanceledException)
    {
    }
    catch (Exception ex)
    {
      _log.Error("Elegoo connection loop did not stop cleanly", ex);
    }
    finally
    {
      lock (_connectionLock)
      {
        _connectionTask = Task.CompletedTask;
      }
    }

    // Belt and braces: drain anything a publication started outside the loop left behind before the sink
    // is dropped. Bounded, because a sink that ignores cancellation must not stall a monitoring restart.
    if (_publisher is not null)
    {
      using var drainTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
      try
      {
        await _publisher.DrainAsync(drainTimeout.Token);
      }
      catch (OperationCanceledException)
      {
        _log.Warn("Timed out waiting for Elegoo status publications to finish");
      }
    }

    _webSocket?.Dispose();
    _webSocket = null;
    _cancellationTokenSource?.Dispose();
    _cancellationTokenSource = null;
    _publisher = null;
    _sink = null;
    _lifetimeCts?.Dispose();
    _lifetimeCts = null;
  }

  public async ValueTask DisposeAsync() => await StopAsync();

  void StopTimer()
  {
    if (_timer is null)
      return;

    // Disposing is enough to stop the callback: the handler is a closure over this session's publisher,
    // so there is no method group to subtract, and a disposed timer raises no further ticks.
    _timer.Dispose();
    _timer = null;
  }

  async void OnTimerElapsed(MachineStatusPublisher publisher)
  {
    try
    {
      // A tick that lands after this session was retired must not act on whatever session replaced it.
      if (publisher.IsSessionDead)
        return;

      var isConnected = _webSocket is { State: WebSocketState.Open };

      // Retry a status the sink never accepted, regardless of socket state. A failed Offline is exactly
      // the case where no newer status will arrive on its own, so without this the host keeps showing
      // the printer as online for the whole outage.
      if (publisher.NeedsRetry)
      {
        await publisher.RepublishAsync(LifetimeToken);
      }
      else if (isConnected
        && publisher.LastPublished is { State: not MachineState.Offline }
        // Paced from the last status the sink actually accepted, not from the last frame received.
        // PublishAsync suppresses a status equal to the last one delivered, so a printer sending
        // identical frames faster than the interval would keep postponing the refresh forever and
        // the host would stop receiving updates for a live connection.
        && QuietLongEnough(publisher))
      {
        // Periodically re-emit while connected, as the polling contract requires for real-time
        // providers. Refresh bypasses duplicate suppression, which would otherwise drop it.
        await publisher.RefreshAsync(LifetimeToken);
      }

      if (_webSocket == null || _webSocket.State != WebSocketState.Open)
      {
        StartConnection(publisher);
      }
    }
    catch (Exception ex)
    {
      // This callback is the one place an exception could still escape into the host, so swallow it
      // and let the next tick retry.
      _log.Error("Elegoo timer tick failed", ex);
    }
  }

  /// <summary>
  /// True when nothing has reached the sink for a full polling interval, so a keep-alive is due.
  /// Never delivered counts as quiet: the first status must go out immediately.
  ///
  /// Paced from the monotonic <see cref="MachineStatusPublisher.TimeSinceLastDelivery"/> so a backward
  /// clock adjustment cannot stall the keep-alive and make a connected idle machine look offline.
  /// </summary>
  bool QuietLongEnough(MachineStatusPublisher publisher) =>
    publisher.TimeSinceLastDelivery is not { } elapsed
      || elapsed >= TimeSpan.FromMilliseconds(_timer?.Interval ?? 0);

  async Task Connect(MachineStatusPublisher publisher)
  {
    if (_machine is null || _stopped)
      return;

    if (!await _connectionSemaphore.WaitAsync(0))
      return;

    try
    {
      if (_webSocket != null && _webSocket.State == WebSocketState.Open)
        return;

      _cancellationTokenSource?.Cancel();
      _cancellationTokenSource = new CancellationTokenSource();

      _webSocket?.Dispose();
      _webSocket = new ClientWebSocket();

      var webSocketUri = _machine?.WebSocketUri;
      if (webSocketUri == null)
        return;

      await _webSocket.ConnectAsync(webSocketUri, _cancellationTokenSource.Token);
      await OnConnected(_cancellationTokenSource.Token);

      // Join the keepalive before completing this connection's teardown.
      var connectionCancellation = _cancellationTokenSource;
      var keepAliveTask = KeepAliveAsync(connectionCancellation.Token);
      try
      {
        await ReceiveLoop(publisher);
      }
      finally
      {
        connectionCancellation.Cancel();
        await keepAliveTask;
      }

      if (!_stopped)
        await PublishOfflineAsync(publisher);
    }
    catch (Exception ex)
    {
      _webSocket?.Dispose();
      _webSocket = null;

      // Stopping or reconnecting cancels the token mid-receive, which surfaces here as a cancellation.
      // That is an expected teardown rather than a connection failure, so it must not be logged as an
      // error with a stack trace.
      if (!_stopped)
      {
        _log.Error("WebSocket connection failed", ex);
        await PublishOfflineAsync(publisher);
      }
    }
    finally
    {
      _connectionSemaphore.Release();
    }
  }

  async Task PublishOfflineAsync(MachineStatusPublisher publisher)
  {
    // A disconnect callback delayed until after a restart belongs to a retired session; the printer has
    // already reconnected under a new publisher, so emitting Offline here would be wrong.
    if (_machine is null || publisher.IsSessionDead)
      return;

    // Drain first so a status captured before the disconnect cannot be delivered after Offline. Bounded,
    // because this runs from the connection loop and a stuck sink must not wedge teardown.
    using (var drainTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(2)))
    {
      try
      {
        await publisher.DrainAsync(drainTimeout.Token);
      }
      catch (OperationCanceledException)
      {
      }
    }

    await publisher.PublishOfflineAsync(LifetimeToken);
  }

  /// <summary>
  /// Periodically pings the printer while connected.
  ///
  /// Without traffic on an idle socket, a connection that dies silently (printer reboot, dropped
  /// Wi-Fi, an intermediary reaping the flow) is not noticed until the next status change, because
  /// <see cref="ClientWebSocket"/> has no keepalive configured here. A failed send leaves the socket
  /// in a non-Open state, which the receive loop and the reconnect timer then handle as usual.
  /// </summary>
  async Task KeepAliveAsync(CancellationToken cancellationToken)
  {
    try
    {
      using var timer = new PeriodicTimer(_keepAliveInterval);
      while (await timer.WaitForNextTickAsync(cancellationToken))
      {
        if (_webSocket is not { State: WebSocketState.Open })
          return;

        await SendCommand(PingCommand, cancellationToken);
      }
    }
    catch (OperationCanceledException)
    {
      // Normal teardown of the connection.
    }
    catch (Exception ex)
    {
      // A send that failed because the socket went away is handled by the receive loop and the
      // reconnect timer; logging it here would only duplicate what they report.
      _log.Debug($"Elegoo keepalive stopped: {ex.Message}");
    }
  }

  async Task OnConnected(CancellationToken cancellationToken)
  {
    await SendCommand(PingCommand, cancellationToken);
    await SendMessage(BuildMessage(EnableCameraCommand, new { Enable = 1 }), cancellationToken);
  }

  async Task ReceiveLoop(MachineStatusPublisher publisher)
  {
    while (_cancellationTokenSource?.IsCancellationRequested == false)
    {
      if (_webSocket == null || _webSocket.State != WebSocketState.Open)
        break;

      var buffer = new byte[4096];
      using var ms = new MemoryStream();
      WebSocketReceiveResult receiveResult;
      do
      {
        receiveResult = await _webSocket.ReceiveAsync(new ArraySegment<byte>(buffer), _cancellationTokenSource.Token);
        if (receiveResult.MessageType == WebSocketMessageType.Close)
          return;
        ms.Write(buffer, 0, receiveResult.Count);
      } while (!receiveResult.EndOfMessage);

      var messageText = Encoding.UTF8.GetString(ms.ToArray());
      await HandleIncomingMessage(messageText, publisher);
    }
  }

  async Task HandleIncomingMessage(string messageText, MachineStatusPublisher publisher)
  {
    if (string.IsNullOrWhiteSpace(messageText))
      return;

    Message? message = null;
    try
    {
      message = JsonSerializer.Deserialize<Message>(messageText);
    }
    catch (Exception ex)
    {
      _log.Error($"Failed to deserialize message: {messageText}", ex);
    }

    if (message?.Status == null || _machine is null)
      return;

    var status = new MachineStatus
    {
      MachineId = _machine.Id,
      State = message.Status.PrintInfo?.Status switch
      {
        (int)ElegooMachineState.Printing => MachineState.Operational,
        (int)ElegooMachineState.Resuming => MachineState.Operational,
        (int)ElegooMachineState.Paused => MachineState.Paused,
        (int)ElegooMachineState.Pausing => MachineState.Paused,
        _ => MachineState.Idle,
      },
      Temperatures = new()
      {
        {
          0,
          new MachineTemperatureStatus
          {
            HeaterIndex = 0,
            Actual = message.Status.TempOfHotbed,
            Target = message.Status.TempTargetHotbed,
          }
        },
        {
          1,
          new MachineTemperatureStatus
          {
            HeaterIndex = 1,
            Actual = message.Status.TempOfNozzle,
            Target = message.Status.TempTargetNozzle,
          }
        },
      },
    };

    if (status.State != MachineState.Idle)
    {
      var totalTicks = message.Status.PrintInfo?.TotalTicks ?? 0;
      var currentTicks = message.Status.PrintInfo?.CurrentTicks ?? 0;
      status = status with
      {
        Progress = message.Status.PrintInfo?.Progress ?? 0,
        EstimatedTimeRemaining = (int)Math.Max(0, totalTicks - currentTicks),
        ElapsedJobTime = (int)currentTicks,
      };
    }

    // Lifetime token, not the connection's: the connection token is cancelled on every disconnect, which
    // would abandon a status that still needs delivering, and would not help shutdown at all.
    await publisher.PublishAsync(status, LifetimeToken);
  }

  Task SendCommand(int command, CancellationToken cancellationToken) =>
    SendMessage(BuildMessage(command, Array.Empty<object>()), cancellationToken, throwOnFailure: false);

  Task SendControlCommand(int command, CancellationToken cancellationToken) =>
    SendMessage(BuildMessage(command, Array.Empty<object>()), cancellationToken, throwOnFailure: true);

  static object BuildMessage(int command, object data) =>
    new
    {
      Id = string.Empty,
      Data = new
      {
        Cmd = command,
        Data = data,
        RequestID = Guid.NewGuid().ToString("N"),
        MainboardID = string.Empty,
        TimeStamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        From = 1,
      },
    };

  async Task SendMessage(object message, CancellationToken cancellationToken, bool throwOnFailure = false)
  {
    var webSocket = _webSocket;
    if (webSocket is not { State: WebSocketState.Open })
    {
      if (throwOnFailure)
        throw new InvalidOperationException($"{MachineType} is not connected; command was not sent.");
      return;
    }

    try
    {
      await _sendGate.WaitAsync(cancellationToken);
      try
      {
        var messageText = JsonSerializer.Serialize(message);
        var buffer = Encoding.UTF8.GetBytes(messageText);
        await webSocket.SendAsync(new ArraySegment<byte>(buffer), WebSocketMessageType.Text, true, cancellationToken);
      }
      finally
      {
        _sendGate.Release();
      }
    }
    catch (OperationCanceledException) when (throwOnFailure)
    {
      throw;
    }
    catch (Exception ex)
    {
      // A send racing a deliberate stop fails for a known reason; the keepalive in particular is
      // expected to lose its race against teardown sometimes.
      if (!_stopped)
        _log.Error($"Failed to send message: {message}", ex);

      if (throwOnFailure)
        throw new InvalidOperationException($"Failed to send command to {MachineType}.", ex);
    }
  }
}
