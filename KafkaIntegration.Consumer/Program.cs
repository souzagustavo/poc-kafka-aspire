using Confluent.Kafka;
using KafkaIntegration.Consumer;
using KafkaIntegration.Contracts;

var builder = Host.CreateApplicationBuilder(args);

builder.AddKafkaConsumer<string, string>("kafka", settings =>
{
    settings.Config.AutoOffsetReset = AutoOffsetReset.Earliest;
    settings.Config.GroupId = builder.Configuration["Kafka:Consumer:GroupId"];

    if (Convert.ToBoolean(builder.Configuration["Kafka:UseSaslSsl"]))
    {
        settings.Config.SecurityProtocol = SecurityProtocol.SaslSsl;
        settings.Config.SaslMechanism = SaslMechanism.Plain;
        settings.Config.SaslUsername = builder.Configuration["Kafka:SaslUsername"];
        settings.Config.SaslPassword = builder.Configuration["Kafka:SaslPassword"];
    }
});
//}, configureBuilder: configureBuilder => configureBuilder.SetValueDeserializer(new OrderMessageSerializer()));


builder.Services.AddHostedService<KafkaConsumerWorker>();

builder.Build().Run();