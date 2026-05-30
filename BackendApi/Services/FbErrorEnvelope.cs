using BackendApi.Models;
using System.Text.Json.Serialization;

namespace BackendApi.Services
{
    public sealed class FbErrorEnvelope
    {
        [JsonPropertyName("error")]
        public FbError? Error { get; set; }
    }
}
