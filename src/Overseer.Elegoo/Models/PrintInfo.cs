namespace Overseer.Elegoo.Models;

public class PrintInfo
{
  public int Status { get; set; }
  public int CurrentLayer { get; set; }
  public int TotalLayers { get; set; }
  public decimal CurrentTicks { get; set; }
  public decimal TotalTicks { get; set; }
  public int PrintSpeedPct { get; set; }
  public int Progress { get; set; }
}
