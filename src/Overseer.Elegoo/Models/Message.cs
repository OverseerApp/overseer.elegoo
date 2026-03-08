namespace Overseer.Elegoo.Models;

public class Message
{
  public Status? Status { get; set; }
  public string? MainboardID { get; set; }
  public long Timestamp { get; set; }
  public string? Topic { get; set; }
}
