using System.Net.WebSockets;
using Overseer.Elegoo.Models;
using Overseer.Server.Integration.Machines;

namespace Overseer.Elegoo.IntegrationTests;

/// <summary>
/// Covers the two behaviours that only show up on a live connection: a deliberate stop must not be
/// reported as a connection failure, and an idle connection must keep sending keepalives.
///
/// These run against <see cref="FakeElegooServer"/> on port 3030, the only port the provider can
/// connect to, so they are integration tests rather than unit tests.
/// </summary>
public class ElegooConnectionLifecycleTests
{
  static ElegooMachine CreateMachine() =>
    new()
    {
      Id = 1,
      Name = "Test Elegoo",
      IpAddress = "127.0.0.1",
    };

  [Fact]
  public async Task StoppingTheProviderDoesNotLogAConnectionFailure()
  {
    await using var server = new FakeElegooServer();
    var logger = new RecordingPluginLogger();
    // Short enough that the keepalive is running when the provider is stopped, which is the race
    // that used to surface as an error.
    await using var provider = new ElegooMachineProvider(logger, TimeSpan.FromMilliseconds(50));

    await provider.StartAsync(CreateMachine(), 1000, new CollectingStatusSink());
    await server.Connected.Task.WaitAsync(TimeSpan.FromSeconds(15));

    await provider.StopAsync();

    // The teardown cancels an in-flight receive and races the keepalive's send. Neither is a fault,
    // so nothing may be logged as an error.
    Assert.Empty(logger.Errors);
  }

  [Fact]
  public async Task AnIdleConnectionKeepsSendingKeepalivePings()
  {
    await using var server = new FakeElegooServer();
    await using var provider = new ElegooMachineProvider(NullPluginLogger.Instance, TimeSpan.FromMilliseconds(50));

    await provider.StartAsync(CreateMachine(), 1000, new CollectingStatusSink());
    await server.Connected.Task.WaitAsync(TimeSpan.FromSeconds(15));

    // The handshake sends a ping and a camera enable; wait for the printer to go quiet on its own,
    // then confirm the only traffic after that is ours.
    await Task.Delay(600);
    var afterHandshake = server.ReceivedCommands.Count;
    await Task.Delay(400);

    var afterIdle = server.ReceivedCommands.ToArray();
    Assert.True(
      afterIdle.Length - afterHandshake >= 2,
      $"Expected repeated keepalive pings while idle, saw {afterIdle.Length - afterHandshake} messages."
    );
    Assert.All(afterIdle.Skip(afterHandshake), cmd => Assert.Equal(0, cmd));
  }

  [Fact]
  public async Task TheKeepaliveStopsWhenTheProviderStops()
  {
    await using var server = new FakeElegooServer();
    await using var provider = new ElegooMachineProvider(NullPluginLogger.Instance, TimeSpan.FromMilliseconds(50));

    await provider.StartAsync(CreateMachine(), 1000, new CollectingStatusSink());
    await server.Connected.Task.WaitAsync(TimeSpan.FromSeconds(15));
    await Task.Delay(200);

    await provider.StopAsync();
    var atStop = server.ReceivedCommands.Count;
    await Task.Delay(300);

    Assert.Equal(atStop, server.ReceivedCommands.Count);
  }

  [Fact]
  public async Task StatusesStillArriveWithTheKeepaliveRunning()
  {
    await using var server = new FakeElegooServer();
    var sink = new CollectingStatusSink();
    await using var provider = new ElegooMachineProvider(NullPluginLogger.Instance, TimeSpan.FromMilliseconds(50));

    await provider.StartAsync(CreateMachine(), 1000, sink);
    await server.Connected.Task.WaitAsync(TimeSpan.FromSeconds(15));

    await server.SendStatusAsync((int)ElegooMachineState.Printing);
    var status = await sink.WaitForStatusAsync(TimeSpan.FromSeconds(15));

    Assert.Equal(MachineState.Operational, status.State);
    Assert.Equal(42, status.Progress);
  }

  /// <summary>
  /// Records error entries so a test can assert the provider stayed quiet.
  /// </summary>
  sealed class RecordingPluginLogger : Overseer.Server.Integration.IPluginLogger
  {
    public List<string> Errors { get; } = [];

    public void Debug(string message) { }

    public void Info(string message) { }

    public void Warn(string message) { }

    public void Error(string message, Exception? exception = null) => Errors.Add(message);
  }
}
