// The released .NET SDK. Usage: trial flow OTHER_APP ACTIVITIES | trial other
// The lines START, STOPPED, SCHEDULED and RESULT are read by failure.py. python_app.py writes the same ones.
using Dapr.Workflow;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var role = args[0];
var host = Host.CreateDefaultBuilder().ConfigureServices(services => services.AddDaprWorkflow(options =>
{
    if (role == "flow") options.RegisterWorkflow<Flow>();
    else options.RegisterActivity<Quick>();
})).Build();
await host.StartAsync();
if (role != "flow")
{
    await host.WaitForShutdownAsync();
    return;
}
await using var scope = host.Services.CreateAsyncScope();
var client = scope.ServiceProvider.GetRequiredService<DaprWorkflowClient>();
await Task.Delay(3000);
var began = DateTime.UtcNow;
const string id = "trial";
try
{
    await client.ScheduleNewWorkflowAsync(nameof(Flow), id, new Work(args[1], int.Parse(args[2])));
}
catch (Exception e) when (File.Exists("flow.pid"))
{
    // The daprd was stopped before it answered this call. The workflow is there already.
    Console.WriteLine($"SCHEDULE {e.GetType().Name}");
}
Console.WriteLine("SCHEDULED");
using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(int.Parse(Environment.GetEnvironmentVariable("TRIAL_WAIT")!)));
while (true)
{
    try
    {
        var state = await client.WaitForWorkflowCompletionAsync(id, cancellation: wait.Token);
        Console.WriteLine($"RESULT {state.RuntimeStatus} after {(DateTime.UtcNow - began).TotalSeconds:F1} s");
        return;
    }
    catch (Exception e) when (!wait.IsCancellationRequested)
    {
        // The sidecar cannot answer now. Ask again.
        Console.WriteLine($"WAIT {e.GetType().Name}");
        await Task.Delay(2000);
    }
    catch (Exception e)
    {
        Console.WriteLine($"RESULT UNFINISHED after {(DateTime.UtcNow - began).TotalSeconds:F1} s: {e.GetType().Name}");
        return;
    }
}

public sealed record Work(string App, int Activities);

// One activity comes after a timer of 6 seconds, so that the store already refuses. Many are sent in the first turn.
public sealed class Flow : Workflow<Work, int>
{
    public override async Task<int> RunAsync(WorkflowContext context, Work work)
    {
        if (work.Activities == 1) await context.CreateTimer(TimeSpan.FromSeconds(6));
        var calls = Enumerable.Range(0, work.Activities).Select(i =>
            context.CallActivityAsync<string>(nameof(Quick), $"{i}", new WorkflowTaskOptions(TargetAppId: work.App)));
        return (await Task.WhenAll(calls)).Length;
    }
}

public sealed class Quick : WorkflowActivity<string, string>
{
    public override async Task<string> RunAsync(WorkflowActivityContext context, string input)
    {
        Stop.Count();
        Console.WriteLine($"START {context.TaskExecutionKey}");
        await Task.Delay(100);
        return "done";
    }
}

// The start number KILL_AT stops the daprd of the workflow, whose process id is in flow.pid, with the signal STOP_SIGNAL.
public static class Stop
{
    private static int starts;
    [System.Runtime.InteropServices.DllImport("libc")] private static extern int kill(int pid, int signal);
    public static void Count()
    {
        if (Interlocked.Increment(ref starts).ToString() != Environment.GetEnvironmentVariable("KILL_AT")) return;
        var result = kill(int.Parse(File.ReadAllText("flow.pid")), int.Parse(Environment.GetEnvironmentVariable("STOP_SIGNAL")!));
        Console.WriteLine($"STOPPED {result}");
    }
}
