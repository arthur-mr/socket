using SocketChat;
using System.Net.Sockets;

if (args.Length < 2)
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
    if (!int.TryParse(args[0], out var minhaPorta))
    {
        PrintarUso();
        return 1;
    }

    var meuNome = args[1].Trim();
    if (string.IsNullOrWhiteSpace(meuNome))
    {
        PrintarUso();
        return 1;
    }

    var peersIniciais = new List<(string Host, int Porta)>();
    for (int i = 2; i < args.Length; i++)
    {
        var arg = args[i];
        if (arg.Contains(':'))
        {
            var pedacos = arg.Split(':');
            if (pedacos.Length == 2 && int.TryParse(pedacos[1], out var porta))
            {
                peersIniciais.Add((pedacos[0], porta));
            }
            else
            {
                PrintarUso();
                return 1;
            }
        }
        else if (i + 1 < args.Length && int.TryParse(args[i + 1], out var portaSeguinte))
        {
            peersIniciais.Add((arg, portaSeguinte));
            i++;
        }
        else
        {
            PrintarUso();
            return 1;
        }
    }

    await SessaoChat.ExecutarAsync(minhaPorta, meuNome, peersIniciais, cancellationToken.Token);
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

static void PrintarUso()
{
    Console.WriteLine("Uso: SocketChat <sua_porta> <seu_nome> [host_do_amigo:porta ou host_do_amigo porta...]");
    Console.WriteLine();
    Console.WriteLine("Parâmetros:");
    Console.WriteLine("  <sua_porta>       (Obrigatório) A porta em que você vai escutar por conexões.");
    Console.WriteLine("  <seu_nome>        (Obrigatório) Seu apelido no chat.");
    Console.WriteLine("  [amigo]           (Opcional) Host e porta do peer (ex: 192.168.1.15:5001 ou 192.168.1.15 5001).");
    Console.WriteLine();
    Console.WriteLine("Exemplos:");
    Console.WriteLine("  dotnet run -- 5000 Joao");
    Console.WriteLine("  dotnet run -- 5000 Joao 192.168.1.15:5001");
    Console.WriteLine("  dotnet run -- 5000 Joao 192.168.1.15 5001");
}