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
    var tcs = new TaskCompletionSource<MachineStatus>();

    provider.StatusUpdated += (s, e) =>
    {
      tcs.TrySetResult(e.Status);
    };

    provider.Start(1000, machine);

    var delayTask = Task.Delay(TimeSpan.FromSeconds(15));
    var completedTask = await Task.WhenAny(tcs.Task, delayTask);

    provider.Stop();

    if (completedTask == delayTask)
    {
      throw new TimeoutException("Timed out waiting for status update.");
    }

    return await tcs.Task;
  }

  [Fact]
  public async Task TestIdleState()
  {
    // Setup: Elegoo printer should be connected but not printing.
    var machine = CreateMachine();
    using var provider = new ElegooMachineProvider();

    var status = await GetStatusAsync(provider, machine);

    Assert.Equal(MachineState.Idle, status.State);
  }

  [Fact]
  public async Task TestPrintingState()
  {
    // Setup: Elegoo printer should be actively printing a job.
    var machine = CreateMachine();
    using var provider = new ElegooMachineProvider();

    var status = await GetStatusAsync(provider, machine);

    Assert.Equal(MachineState.Operational, status.State);
  }
}
