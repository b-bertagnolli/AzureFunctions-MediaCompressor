using System;
using System.Diagnostics;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using Azure.Storage.Blobs;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Extensions.EventGrid;
using Microsoft.Extensions.Logging;

namespace MediaCompressor
{
    public class AudioProcessor
    {
        private readonly ILogger _logger;
        private readonly BlobServiceClient _blobServiceClient;

        public AudioProcessor(ILoggerFactory loggerFactory)
        {
            _logger = loggerFactory.CreateLogger<AudioProcessor>();

            // Grabs the connection string from your local.settings.json or Azure App Settings
            string connectionString = Environment.GetEnvironmentVariable("AzureWebJobsStorage");
            _blobServiceClient = new BlobServiceClient(connectionString);
        }

        [Function("AudioProcessor")]
        public async Task Run([EventGridTrigger] EventGridEvent eventGridEvent)
        {
            _logger.LogInformation($"Event Grid trigger fired. Event Type: {eventGridEvent.EventType}");

            // Parse the Event Grid payload to get the blob URL
            var eventData = JsonSerializer.Deserialize<JsonElement>(eventGridEvent.Data.ToString());
            string blobUrl = eventData.GetProperty("url").GetString();

            if (string.IsNullOrEmpty(blobUrl)) return;

            // Extract container and blob name from the URL
            var uri = new Uri(blobUrl);
            string blobName = Path.GetFileName(uri.LocalPath);

            string rawContainerName = "raw-audio-ingest";
            string archiveContainerName = "compressed-audio-archive";

            string localRawPath = $"/tmp/{blobName}";
            string localMp3Path = $"/tmp/{Path.GetFileNameWithoutExtension(blobName)}.mp3";

            try
            {
                // 1. Download the raw uncompressed PCM audio
                _logger.LogInformation($"Downloading raw blob: {blobName}");
                var sourceContainer = _blobServiceClient.GetBlobContainerClient(rawContainerName);
                var sourceBlob = sourceContainer.GetBlobClient(blobName);
                await sourceBlob.DownloadToAsync(localRawPath);

                // 2. Compress using FFmpeg
                _logger.LogInformation("Starting FFmpeg compression...");
                CompressAudio(localRawPath, localMp3Path);

                // 3. Upload the compressed MP3 to the archive container
                _logger.LogInformation("Uploading compressed MP3 to archive...");
                var archiveContainer = _blobServiceClient.GetBlobContainerClient(archiveContainerName);
                var archiveBlob = archiveContainer.GetBlobClient(Path.GetFileName(localMp3Path));
                await archiveBlob.UploadAsync(localMp3Path, overwrite: true);

                // 4. Clean up: Delete the raw blob to save storage costs
                _logger.LogInformation("Deleting raw blob...");
                await sourceBlob.DeleteIfExistsAsync();
            }
            catch (Exception ex)
            {
                _logger.LogError($"Error processing audio: {ex.Message}");
                throw;
            }
            finally
            {
                // 5. Clean up local temp files
                if (File.Exists(localRawPath)) File.Delete(localRawPath);
                if (File.Exists(localMp3Path)) File.Delete(localMp3Path);
            }
        }

        private void CompressAudio(string inputPath, string outputPath)
        {
            // Point to the ffmpeg binary that gets copied to the output directory
            string ffmpegPath = Path.Combine(AppContext.BaseDirectory, "ffmpeg");

            // Ensure the binary is executable in the Linux environment
            var chmod = new Process
            {
                StartInfo = new ProcessStartInfo
                {
                    FileName = "chmod",
                    Arguments = $"+x {ffmpegPath}",
                    RedirectStandardOutput = true,
                    UseShellExecute = false
                }
            };
            chmod.Start();
            chmod.WaitForExit();

            // Run the compression: 16kHz, Mono, Raw PCM to MP3
            var process = new Process
            {
                StartInfo = new ProcessStartInfo
                {
                    FileName = ffmpegPath,
                    Arguments = $"-f s16le -ar 16000 -ac 1 -i {inputPath} -codec:a libmp3lame -qscale:a 4 {outputPath}",
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    UseShellExecute = false,
                    CreateNoWindow = true
                }
            };

            process.Start();
            string errorOutput = process.StandardError.ReadToEnd(); // FFmpeg writes output to stderr
            process.WaitForExit();

            if (process.ExitCode != 0)
            {
                throw new Exception($"FFmpeg failed with exit code {process.ExitCode}: {errorOutput}");
            }
        }
    }

    // Required model for parsing Event Grid payloads
    public class EventGridEvent
    {
        public string Id { get; set; }
        public string EventType { get; set; }
        public string Subject { get; set; }
        public DateTime EventTime { get; set; }
        public object Data { get; set; }
    }
}