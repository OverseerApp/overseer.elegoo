using System.Text.Json.Serialization;
using Overseer.Server.Integration.Machines;

namespace Overseer.Elegoo;

[MachineType("Elegoo")]
public record ElegooMachine : Machine
{
  public ElegooMachine() { }

  public ElegooMachine(Machine? machine)
  {
    if (machine is not null)
    {
      MachineType = machine.MachineType;
      Id = machine.Id;
      Name = machine.Name;
      Disabled = machine.Disabled;
      WebcamUrl = machine.WebcamUrl;
      WebcamOrientation = machine.WebcamOrientation;
      Tools = machine.Tools;
      SortIndex = machine.SortIndex;
      Properties = machine.Properties;
    }
  }

  [MachineProperty(
    displayName: "IP Address",
    description: "The IP address of the Elegoo printer (e.g., 192.168.1.100).",
    isRequired: true,
    displayType: MachinePropertyDisplayType.SetupOnly
  )]
  public string? IpAddress
  {
    get => GetProperty<string?>(nameof(IpAddress));
    set => SetProperty(nameof(IpAddress), value ?? string.Empty);
  }

  [MachineProperty(displayName: "Website Url", description: "The URL of the Elegoo printer's web interface.", isIgnored: true)]
  public string? Url
  {
    get => GetProperty<string?>(nameof(Url));
    set => SetProperty(nameof(Url), value ?? string.Empty);
  }

  [JsonIgnore]
  internal Uri? WebSocketUri
  {
    get
    {
      if (string.IsNullOrWhiteSpace(IpAddress))
        return null;

      return new Uri($"ws://{IpAddress}/websocket");
    }
  }
}
