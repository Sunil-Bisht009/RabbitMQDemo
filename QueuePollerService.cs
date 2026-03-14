using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace RabbitMQDemo;

public class QueuePollerService
{
    private readonly HttpClient _http;
    private readonly TimeSpan _interval;

    public QueuePollerService(RabbitMQConfig config, TimeSpan? interval = null)
    {
        _interval = interval ?? TimeSpan.FromMinutes(1);

        _http = new HttpClient();
        var credentials = Convert.ToBase64String(Encoding.ASCII.GetBytes($"{config.Username}:{config.Password}"));
        _http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", credentials);
        _http.BaseAddress = new Uri($"http://{config.Host}:{config.ManagementPort}");
    }

    public async Task RunAsync(CancellationToken ct)
    {
        Console.WriteLine($"[QueuePoller] Started — polling every {_interval.TotalSeconds}s");

        while (!ct.IsCancellationRequested)
        {
            await PollAsync();
            try { await Task.Delay(_interval, ct); }
            catch (OperationCanceledException) { break; }
        }

        Console.WriteLine("[QueuePoller] Stopped.");
    }

    private async Task PollAsync()
    {
        try
        {
            var response = await _http.GetAsync("/api/queues");
            response.EnsureSuccessStatusCode();

            var json = await response.Content.ReadAsStringAsync();
            var queues = JsonSerializer.Deserialize<List<QueueInfo>>(json, new JsonSerializerOptions
            {
                PropertyNameCaseInsensitive = true
            });

            var unattended = queues?.Where(q => q.Consumers == 0).ToList() ?? [];

            Console.WriteLine($"\n[{DateTime.Now:HH:mm:ss}] Unattended queues ({unattended.Count}):");

            if (unattended.Count == 0)
            {
                Console.WriteLine("  All queues have active consumers.");
            }
            else
            {
                Console.WriteLine($"  {"Queue Name",-40} {"Messages Ready",14} {"State",10}");
                Console.WriteLine($"  {new string('-', 68)}");
                foreach (var q in unattended)
                {
                    Console.WriteLine($"  {q.Name,-40} {q.MessagesReady,14} {q.State,10}");
                }
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[QueuePoller] Error: {ex.Message}");
        }
    }

    private class QueueInfo
    {
        [JsonPropertyName("name")]
        public string Name { get; set; } = string.Empty;

        [JsonPropertyName("consumers")]
        public int Consumers { get; set; }

        [JsonPropertyName("messages_ready")]
        public int MessagesReady { get; set; }

        [JsonPropertyName("state")]
        public string State { get; set; } = string.Empty;
    }
}
