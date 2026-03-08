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

  /// <summary>
  /// The webcam URL is integrated into the machine and is not meant to be set by the user.
  /// It is ignored in the UI and should not be modified directly.
  /// </summary>
  [MachineProperty(displayName: "Webcam URL", isIgnored: true)]
  public override string? WebcamUrl
  {
    get => base.WebcamUrl;
    set => base.WebcamUrl = value;
  }

  /// <summary>
  /// Since the webcam URL is integrated into the machine and is not meant to be set by the user,
  /// the orientation is also ignored in the UI and should not be modified directly.
  /// </summary>
  [MachineProperty(isIgnored: true)]
  public override MachineWebcamOrientation? WebcamOrientation
  {
    get => base.WebcamOrientation;
    set => base.WebcamOrientation = value;
  }

  /// <summary>
  /// This is constructed from the IP address and is not meant to be set by the user.
  /// However, if Overseer finds a URL in the properties it will link to the web interface.
  /// </summary>
  [MachineProperty(isIgnored: true)]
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

      return new Uri($"ws://{IpAddress}:3030/websocket");
    }
  }
}
