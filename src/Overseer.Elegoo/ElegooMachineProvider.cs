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
public sealed class ElegooMachineProvider(IPluginLogger log) : IMachineProvider
{
  readonly IPluginLogger _log = log;

  const int PingCommand = 0;
  const int PauseCommand = 129;
  const int ResumeCommand = 131;
  const int CancelCommand = 130;
  const int EnableCameraCommand = 386;

  ElegooMachine? _machine;
  Timer? _timer;
  ClientWebSocket? _webSocket;
  CancellationTokenSource? _cancellationTokenSource;
  Task _connectionTask = Task.CompletedTask;

  // Guards _connectionTask and the "a loop is already running" flag so a reconnect launched from the
  // timer cannot overwrite the task StopAsync needs to await.
  readonly object _connectionLock = new();
  bool _connectionRunning;
  IMachineStatusSink? _sink;
  MachineStatus? _lastStatus;
  DateTime? _lastStatusUpdate;
  bool _republishPending;
  readonly object _statusLock = new();
  readonly SemaphoreSlim _connectionSemaphore = new(1, 1);
  bool _stopped = true;

  public string MachineType => "Elegoo";

  public ValueTask PauseJobAsync(CancellationToken cancellationToken = default) => new(SendCommand(PauseCommand, cancellationToken));

  public ValueTask ResumeJobAsync(CancellationToken cancellationToken = default) => new(SendCommand(ResumeCommand, cancellationToken));

  public ValueTask CancelJobAsync(CancellationToken cancellationToken = default) => new(SendCommand(CancelCommand, cancellationToken));

  public ValueTask StartAsync(Machine machine, int intervalMs, IMachineStatusSink sink, CancellationToken cancellationToken = default)
  {
    ArgumentNullException.ThrowIfNull(machine);
    ArgumentNullException.ThrowIfNull(sink);

    _machine = machine as ElegooMachine ?? new ElegooMachine(machine);
    _sink = sink;

    StopTimer();
    _timer = new Timer(intervalMs) { AutoReset = true };
    _timer.Elapsed += OnTimerElapsed;
    _timer.Start();

    _stopped = false;
    StartConnection();

    return ValueTask.CompletedTask;
  }

  // Launches a connection loop and records it, so StopAsync can await whichever loop is currently
  // active rather than only the one started by StartAsync.
  void StartConnection()
  {
    lock (_connectionLock)
    {
      if (_connectionRunning)
        return;

      _connectionRunning = true;
      _connectionTask = ConnectionAsync();
    }
  }

  async Task ConnectionAsync()
  {
    try
    {
      await Connect();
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

    _cancellationTokenSource?.Cancel();

    if (_webSocket is { State: WebSocketState.Open or WebSocketState.CloseReceived })
    {
      try
      {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await _webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "Stopping", timeout.Token);
      }
      catch (Exception ex)
      {
        _log.Error("Failed to gracefully close WebSocket", ex);
      }
    }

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

    _webSocket?.Dispose();
    _webSocket = null;
    _cancellationTokenSource?.Dispose();
    _cancellationTokenSource = null;
    _sink = null;
  }

  public async ValueTask DisposeAsync() => await StopAsync();

  void StopTimer()
  {
    if (_timer is null)
      return;

    _timer.Elapsed -= OnTimerElapsed;
    _timer.Dispose();
    _timer = null;
  }

  async void OnTimerElapsed(object? sender, ElapsedEventArgs e)
  {
    try
    {
      bool shouldResend = false;
      MachineStatus? statusToResend = null;

      lock (_statusLock)
      {
        if (_lastStatus != null)
        {
          // Re-emit while the last status is still current, and always retry a publication that
          // failed, so a transient sink error does not silently drop the machine's state forever.
          var current =
            _lastStatusUpdate.HasValue
            && DateTime.UtcNow.Subtract(_lastStatusUpdate.Value).TotalMilliseconds <= (_timer?.Interval ?? 0);

          if (_republishPending || current)
          {
            shouldResend = true;
            statusToResend = _lastStatus;
          }
        }
      }

      if (shouldResend && statusToResend != null)
      {
        var token = _cancellationTokenSource?.Token ?? CancellationToken.None;
        var published = await PublishAsync(statusToResend, token);

        lock (_statusLock)
        {
          // Only clear the retry flag if this snapshot is still the current one. A slow publication of
          // an older status must not mark a newer, still-unpublished status as delivered.
          if (published && ReferenceEquals(statusToResend, _lastStatus))
            _republishPending = false;
        }
      }

      if (_webSocket == null || _webSocket.State != WebSocketState.Open)
      {
        StartConnection();
      }
    }
    catch (Exception ex)
    {
      // This callback is the one place an exception could still escape into the host, so swallow it
      // and let the next tick retry.
      _log.Error("Elegoo timer tick failed", ex);
    }
  }

  async Task Connect()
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
      await ReceiveLoop();
    }
    catch (Exception ex)
    {
      _webSocket?.Dispose();
      _webSocket = null;
      _log.Error("WebSocket connection failed", ex);
    }
    finally
    {
      _connectionSemaphore.Release();
    }
  }

  async Task OnConnected(CancellationToken cancellationToken)
  {
    await SendCommand(PingCommand, cancellationToken);
    await SendMessage(BuildMessage(EnableCameraCommand, new { Enable = 1 }), cancellationToken);
  }

  async Task ReceiveLoop()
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
          break;
        ms.Write(buffer, 0, receiveResult.Count);
      } while (!receiveResult.EndOfMessage);

      var messageText = Encoding.UTF8.GetString(ms.ToArray());
      await HandleIncomingMessage(messageText);
    }
  }

  async Task HandleIncomingMessage(string messageText)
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

    lock (_statusLock)
    {
      if (_lastStatus is not null && _lastStatus.Equals(status))
        return;

      _lastStatusUpdate = DateTime.UtcNow;
      _lastStatus = status;
      _republishPending = true;
    }

    var token = _cancellationTokenSource?.Token ?? CancellationToken.None;
    var published = await PublishAsync(status, token);

    lock (_statusLock)
    {
      if (published && ReferenceEquals(status, _lastStatus))
        _republishPending = false;
    }
  }

  async Task<bool> PublishAsync(MachineStatus status, CancellationToken cancellationToken)
  {
    var sink = _sink;
    if (sink is null)
      return false;

    try
    {
      await sink.PublishAsync(status, cancellationToken);
      return true;
    }
    catch when (!cancellationToken.IsCancellationRequested)
    {
      // A failed publish must not break the receive loop; the timer retries until it lands.
      return false;
    }
  }

  Task SendCommand(int command, CancellationToken cancellationToken) =>
    SendMessage(BuildMessage(command, Array.Empty<object>()), cancellationToken);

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

  async Task SendMessage(object message, CancellationToken cancellationToken)
  {
    var webSocket = _webSocket;
    if (webSocket == null)
      return;

    try
    {
      var messageText = JsonSerializer.Serialize(message);
      var buffer = Encoding.UTF8.GetBytes(messageText);
      await webSocket.SendAsync(new ArraySegment<byte>(buffer), WebSocketMessageType.Text, true, cancellationToken);
    }
    catch (Exception ex)
    {
      _log.Error($"Failed to send message: {message}", ex);
    }
  }
}
