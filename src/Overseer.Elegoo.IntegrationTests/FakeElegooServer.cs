using System.Collections.Concurrent;
using System.Net;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;

namespace Overseer.Elegoo.IntegrationTests;

/// <summary>
/// A minimal stand-in for the Elegoo Centauri websocket endpoint, so a provider can be exercised
/// without a physical printer.
///
/// <see cref="ElegooMachine.WebSocketUri"/> is fixed to port 3030, so this has to listen there.
/// </summary>
sealed class FakeElegooServer : IAsyncDisposable
{
  public const int Port = 3030;

  readonly HttpListener _listener = new();
  readonly CancellationTokenSource _lifetime = new();
  readonly Task _acceptLoop;

  public ConcurrentQueue<int> ReceivedCommands { get; } = new();

  /// <summary>
  /// Set when a client connected and completed the handshake, so a test can wait for the provider
  /// to be ready before asserting on traffic or stopping it.
  /// </summary>
  public TaskCompletionSource Connected { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

  WebSocket? _socket;

  public FakeElegooServer()
  {
    // The provider connects by IP address, so the listener has to answer for 127.0.0.1 as well as
    // the host name.
    _listener.Prefixes.Add($"http://127.0.0.1:{Port}/");
    _listener.Prefixes.Add($"http://localhost:{Port}/");
    try
    {
      _listener.Start();
    }
    catch (HttpListenerException ex)
    {
      throw new InvalidOperationException(
        $"Could not listen on port {Port}, which is the only port the Elegoo provider connects to. " +
        $"Stop whatever is using it and run the tests again. ({ex.Message})",
        ex
      );
    }

    _acceptLoop = AcceptLoopAsync(_lifetime.Token);
  }

  async Task AcceptLoopAsync(CancellationToken cancellationToken)
  {
    try
    {
      while (!cancellationToken.IsCancellationRequested)
      {
        HttpListenerContext context;
        try
        {
          context = await _listener.GetContextAsync();
        }
        catch (Exception)
        {
          return; // Listener stopped.
        }

        if (!context.Request.IsWebSocketRequest)
        {
          context.Response.StatusCode = 400;
          context.Response.Close();
          continue;
        }

        _ = HandleClientAsync(context);
      }
    }
    catch (OperationCanceledException)
    {
    }
  }

  async Task HandleClientAsync(HttpListenerContext context)
  {
    var wsContext = await context.AcceptWebSocketAsync(null);
    _socket = wsContext.WebSocket;
    Connected.TrySetResult();

    var buffer = new byte[4096];
    try
    {
      while (_socket.State == WebSocketState.Open && !_lifetime.IsCancellationRequested)
      {
        var result = await _socket.ReceiveAsync(new ArraySegment<byte>(buffer), _lifetime.Token);
        if (result.MessageType == WebSocketMessageType.Close)
        {
          await _socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "closing", _lifetime.Token);
          break;
        }

        var text = Encoding.UTF8.GetString(buffer, 0, result.Count);
        if (TryReadCommand(text, out var command))
          ReceivedCommands.Enqueue(command);
      }
    }
    catch (Exception)
    {
      // The provider disconnected or the test ended; nothing to report from a fake.
    }
  }

  static bool TryReadCommand(string json, out int command)
  {
    command = 0;
    try
    {
      using var doc = JsonDocument.Parse(json);
      return doc.RootElement.TryGetProperty("Data", out var data)
        && data.TryGetProperty("Cmd", out var cmd)
        && cmd.TryGetInt32(out command);
    }
    catch (JsonException)
    {
      return false;
    }
  }

  /// <summary>
  /// Sends a status frame shaped like the printer's, so the provider publishes a status.
  /// </summary>
  public async Task SendStatusAsync(int printStatus, CancellationToken cancellationToken = default)
  {
    var socket = _socket ?? throw new InvalidOperationException("No client connected yet.");
    var json = JsonSerializer.Serialize(
      new
      {
        Status = new
        {
          TempOfNozzle = 210.0,
          TempTargetNozzle = 210,
          TempOfHotbed = 60.0,
          TempTargetHotbed = 60,
          PrintInfo = new
          {
            Status = printStatus,
            Progress = 42,
            CurrentTicks = 100,
            TotalTicks = 200,
          },
        },
      }
    );

    await socket.SendAsync(Encoding.UTF8.GetBytes(json), WebSocketMessageType.Text, true, cancellationToken);
  }

  public async ValueTask DisposeAsync()
  {
    await _lifetime.CancelAsync();

    if (_socket is { State: WebSocketState.Open })
    {
      try
      {
        await _socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "closing", CancellationToken.None);
      }
      catch (Exception)
      {
        // Already gone.
      }
    }

    _listener.Stop();
    _listener.Close();

    try
    {
      await _acceptLoop;
    }
    catch (Exception)
    {
      // Shutdown races the accept loop; either way the listener is closed.
    }
  }
}
