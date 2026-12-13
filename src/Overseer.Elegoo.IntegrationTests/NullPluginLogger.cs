using Overseer.Server.Integration;

namespace Overseer.Elegoo.IntegrationTests;

sealed class NullPluginLogger : IPluginLogger
{
  public static readonly NullPluginLogger Instance = new();

  public void Debug(string message) { }

  public void Info(string message) { }

  public void Warn(string message) { }

  public void Error(string message, Exception? exception = null) { }
}