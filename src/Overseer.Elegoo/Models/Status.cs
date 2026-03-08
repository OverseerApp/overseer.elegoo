namespace Overseer.Elegoo.Models;

public class Status
{
  public int[]? CurrentStatus { get; set; }
  public int TimeLapseStatus { get; set; }
  public int PlatFormType { get; set; }
  public double TempOfHotbed { get; set; }
  public double TempOfNozzle { get; set; }
  public double TempOfBox { get; set; }
  public int TempTargetHotbed { get; set; }
  public int TempTargetNozzle { get; set; }
  public int TempTargetBox { get; set; }
  public string? CurrenCoord { get; set; }
  public FanInfo? CurrentFanSpeed { get; set; }
  public PrintInfo? PrintInfo { get; set; }
}
