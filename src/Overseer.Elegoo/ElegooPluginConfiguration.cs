using Microsoft.Extensions.DependencyInjection;
using Overseer.Server.Integration;
using Overseer.Server.Integration.Machines;

namespace Overseer.Elegoo;

public class ElegooPluginConfiguration : IPluginConfiguration
{
  public void ConfigureServices(IServiceCollection services)
  {
    services.AddTransient<IMachineConfigurationProvider<ElegooMachine>, ElegooMachineConfigurationProvider>();
    services.AddTransient<IMachineProvider<ElegooMachine>, ElegooMachineProvider>();
  }
}
