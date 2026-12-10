using System.Net;
using Overseer.Server.Integration.Common;
using Overseer.Server.Integration.Machines;

namespace Overseer.Elegoo;

public class ElegooMachineConfigurationProvider : IMachineConfigurationProvider
{
  public string MachineType => "Elegoo";

  public Task<Machine> ConfigureAsync(Machine machine, CancellationToken cancellationToken = default)
  {
    var updatedMachine = new ElegooMachine(machine);

    if (string.IsNullOrWhiteSpace(updatedMachine.IpAddress))
    {
      throw new OverseerException("invalid_request");
    }

    if (!IPAddress.TryParse(updatedMachine.IpAddress, out _))
    {
      throw new OverseerException("invalid_request", "The IP address is not valid.");
    }

    // Fixed webcam URL and orientation
    updatedMachine.WebcamUrl = new UriBuilder(updatedMachine.IpAddress)
    {
      Port = 3031,
      Path = "/video",
      Scheme = "http",
    }.Uri.ToString();
    updatedMachine.WebcamOrientation = MachineWebcamOrientation.Default;

    updatedMachine.Url = new UriBuilder(updatedMachine.IpAddress) { Scheme = "http" }.Uri.ToString();

    // One bed heater (index 0), one nozzle heater (index 1), and one extruder (index 0)
    // Currently only supports the Centauri machine, but may work with other single extruder Elegoo machines
    updatedMachine.Tools =
    [
      new MachineTool(MachineToolType.Heater, 0, "bed"),
      new MachineTool(MachineToolType.Heater, 1),
      new MachineTool(MachineToolType.Extruder, 0),
    ];

    return Task.FromResult<Machine>(updatedMachine);
  }
}
