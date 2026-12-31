// The released .NET SDK in the same trial as lost_writes.py. Usage: trial flow OTHER_APP | trial other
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
    await client.ScheduleNewWorkflowAsync(nameof(Flow), id, args[1]);
}
catch (Exception e) when (File.Exists("flow.pid"))
{
    // The daprd was stopped before it answered this call. The workflow is there already.
    Console.WriteLine($"SCHEDULE {e.GetType().Name}");
}
Console.WriteLine("SCHEDULED");
using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(int.Parse(Environment.GetEnvironmentVariable("TRIAL_WAIT") ?? "148")));
while (true)
{
    try
    {
        var state = await client.WaitForWorkflowCompletionAsync(id, cancellation: wait.Token);
        Console.WriteLine($"RESULT {state.RuntimeStatus} after {(DateTime.UtcNow - began).TotalSeconds:F0} s");
        return;
    }
    catch (Exception e) when (!wait.IsCancellationRequested)
    {
        // The sidecar cannot read the state while Redis refuses. Ask again.
        Console.WriteLine($"WAIT {e.GetType().Name}");
        await Task.Delay(2000);
    }
    catch (Exception e)
    {
        Console.WriteLine($"RESULT not finished after {(DateTime.UtcNow - began).TotalSeconds:F0} s: {e.GetType().Name}");
        return;
    }
}

public sealed class Flow : Workflow<string, string>
{
    public override async Task<string> RunAsync(WorkflowContext context, string other)
    {
        var fanOut = other.Split('|');
        if (fanOut.Length == 2)
        {
            var calls = Enumerable.Range(0, int.Parse(fanOut[1])).Select(i => context.CallActivityAsync<string>(nameof(Quick), $"{i}", new WorkflowTaskOptions(TargetAppId: fanOut[0])));
            return $"{(await Task.WhenAll(calls)).Length}";
        }
        await context.CreateTimer(TimeSpan.FromSeconds(6));
        return await context.CallActivityAsync<string>(nameof(Quick), "x", new WorkflowTaskOptions(TargetAppId: other));
    }
}

public sealed class Quick : WorkflowActivity<string, string>
{
    public override async Task<string> RunAsync(WorkflowActivityContext context, string input)
    {
        Stop.Once();
        Console.WriteLine($"START {context.TaskExecutionKey}");
        await Task.Delay(100);
        return "done";
    }
}

// The first activity stops the daprd of the workflow, whose process id is in flow.pid, with the signal STOP_SIGNAL.
public static class Stop
{
    private static int done;
    [System.Runtime.InteropServices.DllImport("libc")] private static extern int kill(int pid, int signal);
    public static void Once()
    {
        if (!File.Exists("flow.pid") || Interlocked.Exchange(ref done, 1) != 0) return;
        var result = kill(int.Parse(File.ReadAllText("flow.pid")), int.Parse(Environment.GetEnvironmentVariable("STOP_SIGNAL")!));
        Console.WriteLine($"STOPPED {result}");
    }
}
