using System.Globalization;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;

namespace MetricsDuck.Sample;

/// <summary>
/// Sends HTTP requests to the sample app itself so both ASP.NET Core server metrics and the
/// custom order instruments produce realistic data without an external load generator.
/// </summary>
internal sealed class TrafficSimulator(
    IServer server,
    IHttpClientFactory httpClientFactory,
    ILogger<TrafficSimulator> logger) : BackgroundService
{
    private static readonly string[] Channels = ["web", "web", "web", "mobile", "mobile", "partner"];

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var address = await WaitForAddressAsync(stoppingToken).ConfigureAwait(false);
        if (address is null)
        {
            logger.LogWarning("Traffic simulation could not find a listening server address.");
            return;
        }

        using var client = httpClientFactory.CreateClient();
        client.BaseAddress = new Uri(address);
        logger.LogInformation("Traffic simulation targeting {Address}.", address);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await SendOneRequestAsync(client, stoppingToken).ConfigureAwait(false);
            }
            catch (HttpRequestException ex)
            {
                logger.LogDebug(ex, "Simulated request failed.");
            }
            catch (TaskCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }

            await Task.Delay(Random.Shared.Next(15, 45), stoppingToken).ConfigureAwait(false);
        }
    }

    private static async Task SendOneRequestAsync(HttpClient client, CancellationToken cancellationToken)
    {
        var roll = Random.Shared.NextDouble();
        if (roll < 0.65)
        {
            var channel = Channels[Random.Shared.Next(Channels.Length)];
            var amount = Random.Shared.NextDouble() < 0.08
                ? -1m
                : Math.Round((decimal)(Random.Shared.NextDouble() * 250) + 1m, 2, MidpointRounding.AwayFromZero);
            using var response = await client.PostAsJsonAsync(
                "/orders",
                new OrderRequest(channel, Random.Shared.Next(1, 5_001), amount),
                cancellationToken).ConfigureAwait(false);
        }
        else if (roll < 0.95)
        {
            var id = Random.Shared.Next(1, 10_000);
            using var response = await client.GetAsync(
                string.Create(CultureInfo.InvariantCulture, $"/orders/{id}"),
                cancellationToken).ConfigureAwait(false);
        }
        else
        {
            using var response = await client.GetAsync("/health", cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task<string?> WaitForAddressAsync(CancellationToken cancellationToken)
    {
        for (var attempt = 0; attempt < 100 && !cancellationToken.IsCancellationRequested; attempt++)
        {
            var address = server.Features.Get<IServerAddressesFeature>()?.Addresses.FirstOrDefault();
            if (!string.IsNullOrEmpty(address))
            {
                return address;
            }

            await Task.Delay(50, cancellationToken).ConfigureAwait(false);
        }

        return null;
    }
}
