using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Timers;
using log4net;
using Overseer.Elegoo.Models;
using Overseer.Server.Integration.Machines;
using Timer = System.Timers.Timer;

namespace Overseer.Elegoo;

public sealed class ElegooMachineProvider : IMachineProvider<ElegooMachine>
{
  static readonly ILog Log = LogManager.GetLogger(typeof(ElegooMachineProvider));

  const int PingCommand = 0;
  const int PauseCommand = 129;
  const int ResumeCommand = 131;
  const int CancelCommand = 130;
  const int EnableCameraCommand = 386;

  public event EventHandler<MachineStatusEventArgs>? StatusUpdated;

  ElegooMachine? _machine;
  Timer? _timer;
  ClientWebSocket? _webSocket;
  CancellationTokenSource? _cancellationTokenSource;
  MachineStatus? _lastStatus;
  DateTime? _lastStatusUpdate;
  readonly object _statusLock = new();
  readonly SemaphoreSlim _connectionSemaphore = new(1, 1);

  public Task PauseJob()
  {
    return SendCommand(PauseCommand);
  }

  public Task ResumeJob()
  {
    return SendCommand(ResumeCommand);
  }

  public Task CancelJob()
  {
    return SendCommand(CancelCommand);
  }

  public void Start<TMachine>(int interval, TMachine machine)
    where TMachine : Machine, new()
  {
    _machine = machine as ElegooMachine ?? new ElegooMachine(machine);

    _timer?.Dispose();
    _timer = new Timer(interval);
    _timer.Elapsed += OnTimerElapsed;
    _timer.AutoReset = true;
    _timer.Start();

    Task.Run(Connect);
  }

  public async void Stop()
  {
    _timer?.Dispose();
    _timer = null;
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
        Log.Error("Failed to gracefully close WebSocket", ex);
      }
    }

    _webSocket?.Dispose();
    _webSocket = null;
    _cancellationTokenSource?.Dispose();
    _cancellationTokenSource = null;
  }

  async void OnTimerElapsed(object? sender, ElapsedEventArgs e)
  {
    bool shouldResend = false;
    MachineStatus? statusToResend = null;

    lock (_statusLock)
    {
      if (
        _lastStatus != null
        && _lastStatusUpdate.HasValue
        && DateTime.UtcNow.Subtract(_lastStatusUpdate.Value).TotalMilliseconds <= (_timer?.Interval ?? 0)
      )
      {
        shouldResend = true;
        statusToResend = _lastStatus;
      }
    }

    if (shouldResend && statusToResend != null)
    {
      StatusUpdated?.Invoke(this, new MachineStatusEventArgs(statusToResend));
    }

    if (_webSocket == null || _webSocket.State != WebSocketState.Open)
    {
      await Connect();
    }
  }

  async Task Connect()
  {
    if (_machine is null)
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
      await OnConnected();
      await ReceiveLoop();
    }
    catch (Exception ex)
    {
      _webSocket?.Dispose();
      _webSocket = null;
      Log.Error("WebSocket connection failed", ex);
    }
    finally
    {
      _connectionSemaphore.Release();
    }
  }

  async Task OnConnected()
  {
    await SendCommand(PingCommand);
    await SendCommand(EnableCameraCommand, new { Enable = 1 });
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
      HandleIncomingMessage(messageText);
    }
  }

  void HandleIncomingMessage(string messageText)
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
      Log.Error($"Failed to deserialize message: {messageText}", ex);
    }

    if (message?.Status == null)
      return;

    var status = new MachineStatus
    {
      MachineId = _machine!.Id,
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
      status.Progress = message.Status.PrintInfo?.Progress ?? 0;
      var totalTicks = message.Status.PrintInfo?.TotalTicks ?? 0;
      var currentTicks = message.Status.PrintInfo?.CurrentTicks ?? 0;
      status.EstimatedTimeRemaining = (int)Math.Max(0, totalTicks - currentTicks);
      status.ElapsedJobTime = (int)currentTicks;
    }

    lock (_statusLock)
    {
      if (_lastStatus is not null && _lastStatus.Equals(status))
        return;

      _lastStatusUpdate = DateTime.UtcNow;
      _lastStatus = status;
    }

    StatusUpdated?.Invoke(this, new MachineStatusEventArgs(status));
  }

  Task SendCommand(int command)
  {
    var message = new
    {
      Id = string.Empty,
      Data = new
      {
        Cmd = command,
        Data = Array.Empty<object>(),
        RequestID = Guid.NewGuid().ToString("N"),
        MainboardID = string.Empty,
        TimeStamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        From = 1,
      },
    };
    return SendMessage(message);
  }

  Task SendCommand(int command, object data)
  {
    var message = new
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
    return SendMessage(message);
  }

  async Task SendMessage(object message)
  {
    if (_webSocket == null)
      return;

    if (_cancellationTokenSource is null || _cancellationTokenSource.IsCancellationRequested)
      return;

    try
    {
      var messageText = JsonSerializer.Serialize(message);
      var buffer = Encoding.UTF8.GetBytes(messageText);
      await _webSocket.SendAsync(new ArraySegment<byte>(buffer), WebSocketMessageType.Text, true, _cancellationTokenSource.Token);
    }
    catch (Exception ex)
    {
      Log.Error($"Failed to send message: {message}", ex);
    }
  }
}
