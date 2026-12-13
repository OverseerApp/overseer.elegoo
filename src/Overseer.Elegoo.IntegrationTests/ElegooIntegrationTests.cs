using Overseer.Server.Integration.Machines;

namespace Overseer.Elegoo.IntegrationTests;

public class ElegooIntegrationTests
{
  private ElegooMachine CreateMachine()
  {
    var ipAddress = Environment.GetEnvironmentVariable("ELEGOO_IP_ADDRESS");

    if (string.IsNullOrEmpty(ipAddress))
    {
      throw new InvalidOperationException("ELEGOO_IP_ADDRESS environment variable is not set.");
    }

    return new ElegooMachine
    {
      Id = 1,
      Name = "Test Elegoo",
      IpAddress = ipAddress,
    };
  }

  private static async Task<MachineStatus> GetStatusAsync(ElegooMachineProvider provider, ElegooMachine machine)
  {
    var sink = new CollectingStatusSink();

    await provider.StartAsync(machine, 1000, sink);

    try
    {
      return await sink.WaitForStatusAsync(TimeSpan.FromSeconds(15));
    }
    finally
    {
      await provider.StopAsync();
    }
  }

  [Fact]
  public async Task TestIdleState()
  {
    // Setup: Elegoo printer should be connected but not printing.
    var machine = CreateMachine();
    await using var provider = new ElegooMachineProvider(NullPluginLogger.Instance);

    var status = await GetStatusAsync(provider, machine);

    Assert.Equal(MachineState.Idle, status.State);
  }

  [Fact]
  public async Task TestPrintingState()
  {
    // Setup: Elegoo printer should be actively printing a job.
    var machine = CreateMachine();
    await using var provider = new ElegooMachineProvider(NullPluginLogger.Instance);

    var status = await GetStatusAsync(provider, machine);

    Assert.Equal(MachineState.Operational, status.State);
  }
}
