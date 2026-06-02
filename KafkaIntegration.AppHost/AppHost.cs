var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("kafka")
    .WithDataVolume("kafka-data")    
    .WithKafkaUI();

var producer = builder.AddProject<Projects.KafkaIntegration_Producer>("producer")
       .WithReference(kafka)
       .WaitFor(kafka)
       .WithReplicas(0);

builder.AddProject<Projects.KafkaIntegration_Consumer>("consumer")
       .WithReference(kafka)
       .WithReplicas(1);

builder.Build().Run();