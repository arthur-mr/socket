using SocketChat;
using System.Net.Sockets;

if (args.Length == 0)
{
    PrintarUso();
    return 1;
}

using var cancellationToken = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cancellationToken.Cancel();
};

try
{
    int minhaPorta = 0;
    string meuNome = string.Empty;
    var portasDosAmiguinhos = new List<int>();

    var primeiroArgumento = args[0].ToLowerInvariant();

    if (int.TryParse(primeiroArgumento, out var minhaPortaFormatada))
    {
        minhaPorta = minhaPortaFormatada;
        meuNome = LerTexto(args, 1, $"peer-{minhaPorta}");

        for (int i = 2; i < args.Length; i++)
        {
            if (int.TryParse(args[i], out var portaDoAmiguinho))
            {
                portasDosAmiguinhos.Add(portaDoAmiguinho);
            }
        }
    }
    else
    {
        PrintarUso();
        return 1;
    }

    await SessaoChat.ExecutarAsync(minhaPorta, meuNome, portasDosAmiguinhos, cancellationToken.Token);
    return 0;
}
catch (OperationCanceledException)
{
    Console.WriteLine("Cancelado.");
    return 0;
}
catch (SocketException ex)
{
    Console.Error.WriteLine($"Erro de socket: {ex.SocketErrorCode} - {ex.Message}");
    return 1;
}

static string LerTexto(string[] args, int index, string fallback) =>
    args.Length > index && !string.IsNullOrWhiteSpace(args[index]) ? args[index] : fallback;

static void PrintarUso()
{
    Console.WriteLine("Uso: SocketChat <sua_porta> [seu_nome] [porta_do_amiguinho]");
    Console.WriteLine();
    Console.WriteLine("Parâmetros:");
    Console.WriteLine("  <sua_porta>       (Obrigatório) A porta em que você vai escutar por conexões.");
    Console.WriteLine("  [seu_nome]        (Opcional) Seu apelido no chat. Padrão: peer-<sua_porta>");
    Console.WriteLine("  [porta_do_amigo]  (Opcional) A porta de um peer para se conectar logo ao iniciar.");
    Console.WriteLine();
    Console.WriteLine("Exemplos:");
    Console.WriteLine("  dotnet run -- 5000");
    Console.WriteLine("  dotnet run -- 5000 Joao");
    Console.WriteLine("  dotnet run -- 5000 Joao 5001");
}