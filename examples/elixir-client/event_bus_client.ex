defmodule EventBusClient do
  @moduledoc """
  NATS Event Bus client for Elixir services.

  Usage:
    {:ok, client} = EventBusClient.start_link("nats://localhost:4222")
    EventBusClient.publish(client, "combat.damage-dealt", %{damage: 500})
    EventBusClient.subscribe(client, "combat.*", fn event -> IO.inspect(event) end)
  """
  use GenServer
  require Logger

  defmodule Event do
    @moduledoc "Game event structure"
    defstruct [
      :event_id,
      :event_type,
      :timestamp,
      :source_service,
      :data,
      :metadata
    ]
  end

  # Client API

  def start_link(nats_url, opts \\ []) do
    GenServer.start_link(__MODULE__, {nats_url, opts}, name: __MODULE__)
  end

  @doc """
  Publish an event to a topic
  """
  def publish(server \\ __MODULE__, topic, data, source_service \\ "elixir-service") do
    GenServer.cast(server, {:publish, topic, data, source_service})
  end

  @doc """
  Subscribe to a topic with a callback function
  """
  def subscribe(server \\ __MODULE__, topic, callback) do
    GenServer.call(server, {:subscribe, topic, callback})
  end

  @doc """
  Queue subscribe (load balanced) to a topic with a callback
  """
  def queue_subscribe(server \\ __MODULE__, topic, queue_group, callback) do
    GenServer.call(server, {:queue_subscribe, topic, queue_group, callback})
  end

  @doc """
  Request/Reply pattern - send request and wait for response
  """
  def request(server \\ __MODULE__, topic, data, timeout \\ 5000) do
    GenServer.call(server, {:request, topic, data}, timeout + 1000)
  end

  # Server Callbacks

  @impl true
  def init({nats_url, _opts}) do
    # Parse NATS URL (simplified)
    uri = URI.parse(nats_url)
    host = uri.host || "localhost"
    port = uri.port || 4222

    # Connect to NATS using Gnat library
    case Gnat.start_link(%{host: host, port: port}) do
      {:ok, conn} ->
        Logger.info("Connected to NATS at #{host}:#{port}")
        {:ok, %{conn: conn, subscriptions: %{}}}

      {:error, reason} ->
        Logger.error("Failed to connect to NATS: #{inspect(reason)}")
        {:stop, reason}
    end
  end

  @impl true
  def handle_cast({:publish, topic, data, source_service}, state) do
    event = %Event{
      event_id: UUID.uuid4(),
      event_type: topic,
      timestamp: System.system_time(:millisecond),
      source_service: source_service,
      data: data,
      metadata: %{
        game_version: "0.1.0",
        region: "us-west-1"
      }
    }

    event_json = Jason.encode!(event)

    case Gnat.pub(state.conn, topic, event_json) do
      :ok ->
        Logger.debug("Published event: #{topic}")
        {:noreply, state}

      {:error, reason} ->
        Logger.error("Failed to publish event: #{inspect(reason)}")
        {:noreply, state}
    end
  end

  @impl true
  def handle_call({:subscribe, topic, callback}, _from, state) do
    case Gnat.sub(state.conn, self(), topic) do
      {:ok, subscription} ->
        new_subs = Map.put(state.subscriptions, topic, {subscription, callback, nil})
        Logger.info("Subscribed to: #{topic}")
        {:reply, :ok, %{state | subscriptions: new_subs}}

      {:error, reason} ->
        Logger.error("Failed to subscribe to #{topic}: #{inspect(reason)}")
        {:reply, {:error, reason}, state}
    end
  end

  @impl true
  def handle_call({:queue_subscribe, topic, queue_group, callback}, _from, state) do
    case Gnat.sub(state.conn, self(), topic, queue_group: queue_group) do
      {:ok, subscription} ->
        new_subs = Map.put(state.subscriptions, topic, {subscription, callback, queue_group})
        Logger.info("Queue subscribed to: #{topic} (queue: #{queue_group})")
        {:reply, :ok, %{state | subscriptions: new_subs}}

      {:error, reason} ->
        Logger.error("Failed to queue subscribe to #{topic}: #{inspect(reason)}")
        {:reply, {:error, reason}, state}
    end
  end

  @impl true
  def handle_call({:request, topic, data}, _from, state) do
    event = %Event{
      event_id: UUID.uuid4(),
      event_type: topic,
      timestamp: System.system_time(:millisecond),
      source_service: "request-client",
      data: data
    }

    event_json = Jason.encode!(event)

    case Gnat.request(state.conn, topic, event_json, receive_timeout: 5000) do
      {:ok, %{body: body}} ->
        response = Jason.decode!(body, keys: :atoms)
        {:reply, {:ok, response}, state}

      {:error, reason} ->
        Logger.error("Request failed: #{inspect(reason)}")
        {:reply, {:error, reason}, state}
    end
  end

  @impl true
  def handle_info({:msg, %{topic: topic, body: body}}, state) do
    # Find the subscription callback
    case Map.get(state.subscriptions, topic) do
      {_subscription, callback, _queue_group} ->
        # Decode event
        event =
          body
          |> Jason.decode!(keys: :atoms)
          |> then(fn map ->
            struct(Event, map)
          end)

        # Call the callback
        callback.(event)

        {:noreply, state}

      nil ->
        Logger.warning("Received message for untracked topic: #{topic}")
        {:noreply, state}
    end
  end

  @impl true
  def terminate(_reason, state) do
    if state.conn do
      Gnat.stop(state.conn)
    end

    :ok
  end
end

# Example usage:
#
# defmodule MyService.Application do
#   use Application
#
#   def start(_type, _args) do
#     children = [
#       {EventBusClient, "nats://localhost:4222"}
#     ]
#
#     opts = [strategy: :one_for_one, name: MyService.Supervisor]
#     Supervisor.start_link(children, opts)
#   end
# end
#
# # In your service code:
# EventBusClient.subscribe("combat.*", fn event ->
#   IO.puts("Combat event: #{event.event_type}")
#   IO.inspect(event.data)
# end)
#
# EventBusClient.publish("combat.damage-dealt", %{
#   attacker_id: "player-123",
#   damage_amount: 500
# })
