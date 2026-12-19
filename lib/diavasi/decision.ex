defmodule Diavasi.Decision do
  @moduledoc """
  How to settle one batch. Send exactly one Ack or one Nack.

  `nil` means `Diavasi.Decision.Ack`. Nack and Renew need a Diavasi server
  0.15.0 or newer. `Diavasi.Decision.RetryAfter` needs 0.16.0 or newer.
  """

  alias Diavasi.Data.V1.{Nack, RecordBatch}

  defmodule Ack do
    @moduledoc "The batch is processed."
    @type t :: %__MODULE__{}
    defstruct []
  end

  defmodule Retry do
    @moduledoc "Requeue with the group's backoff. Class `:NACK_CLASS_RETRYABLE`, poison false."
    @type t :: %__MODULE__{reason: String.t()}
    defstruct reason: ""
  end

  defmodule RetryAfter do
    @moduledoc "Requeue after `ms` milliseconds. Class `:NACK_CLASS_RETRY_AFTER`, poison false."

    @type t :: %__MODULE__{ms: non_neg_integer(), reason: String.t()}
    defstruct [:ms, reason: ""]
  end

  defmodule Poison do
    @moduledoc "Quarantine the batch. Class `:NACK_CLASS_POISON` and poison true."
    @type t :: %__MODULE__{reason: String.t()}
    defstruct reason: ""
  end

  @type t :: Ack.t() | Retry.t() | RetryAfter.t() | Poison.t()
  @type refusal :: Retry.t() | RetryAfter.t() | Poison.t()

  @doc """
  Return `reason` when it is empty or at most 64 bytes of `[a-z0-9_.-]`.

  Raises `ArgumentError` otherwise.

  ## Examples

      iex> Diavasi.Decision.validate_reason("")
      ""
      iex> Diavasi.Decision.validate_reason(String.duplicate("a", 64)) |> byte_size()
      64
      iex> Diavasi.Decision.validate_reason("demo_poison")
      "demo_poison"
      iex> try do
      ...>   Diavasi.Decision.validate_reason(String.duplicate("a", 65))
      ...> rescue
      ...>   ArgumentError -> :too_long
      ...> end
      :too_long
      iex> try do
      ...>   Diavasi.Decision.validate_reason("Nope")
      ...> rescue
      ...>   ArgumentError -> :uppercase
      ...> end
      :uppercase
      iex> try do
      ...>   Diavasi.Decision.validate_reason("bad reason")
      ...> rescue
      ...>   ArgumentError -> :space
      ...> end
      :space
      iex> try do
      ...>   Diavasi.Decision.validate_reason("café")
      ...> rescue
      ...>   ArgumentError -> :non_ascii
      ...> end
      :non_ascii
  """
  @spec validate_reason(String.t()) :: String.t()
  def validate_reason(reason) when is_binary(reason) do
    if byte_size(reason) <= 64 and Regex.match?(~r/^[a-z0-9_.-]*$/, reason) do
      reason
    else
      raise ArgumentError, "invalid nack reason"
    end
  end

  def validate_reason(reason) do
    raise ArgumentError, "invalid nack reason: #{inspect(reason)}"
  end

  @doc """
  Build the `Diavasi.Data.V1.Nack` for `decision`.

  Raises `ArgumentError` for a bad reason and does not encode a frame the caller should send.

  ## Examples

      iex> batch = %Diavasi.Data.V1.RecordBatch{batch_id: 3, attempt_id: 9}
      iex> nack = Diavasi.Decision.to_nack(batch, %Diavasi.Decision.Poison{reason: "demo_poison"})
      iex> {nack.batch_id, nack.attempt_id, nack.poison, nack.class, nack.reason}
      {3, 9, true, :NACK_CLASS_POISON, "demo_poison"}
      iex> retry = Diavasi.Decision.to_nack(batch, %Diavasi.Decision.Retry{})
      iex> {retry.poison, retry.class, retry.reason}
      {false, :NACK_CLASS_RETRYABLE, ""}
      iex> delayed = Diavasi.Decision.to_nack(batch, %Diavasi.Decision.RetryAfter{ms: 250})
      iex> {delayed.class, delayed.retry_after_ms, delayed.poison}
      {:NACK_CLASS_RETRY_AFTER, 250, false}
  """
  @spec to_nack(RecordBatch.t(), refusal()) :: Nack.t()
  def to_nack(%RecordBatch{} = batch, %Retry{reason: reason}) do
    %Nack{
      batch_id: batch.batch_id,
      attempt_id: batch.attempt_id,
      poison: false,
      reason: validate_reason(reason),
      class: :NACK_CLASS_RETRYABLE,
      retry_after_ms: 0
    }
  end

  def to_nack(%RecordBatch{} = batch, %RetryAfter{ms: ms, reason: reason})
      when is_integer(ms) and ms >= 0 do
    %Nack{
      batch_id: batch.batch_id,
      attempt_id: batch.attempt_id,
      poison: false,
      reason: validate_reason(reason),
      class: :NACK_CLASS_RETRY_AFTER,
      retry_after_ms: ms
    }
  end

  def to_nack(%RecordBatch{} = batch, %Poison{reason: reason}) do
    %Nack{
      batch_id: batch.batch_id,
      attempt_id: batch.attempt_id,
      poison: true,
      reason: validate_reason(reason),
      class: :NACK_CLASS_POISON,
      retry_after_ms: 0
    }
  end

  @doc """
  Instants, in milliseconds from the start of the work, when a lease of
  `lease_ms` is renewed while work runs for `work_ms`.

  The first renew is at `L/2`. Each later renew is `L/2` after the previous one.
  A renew at or after `work_ms` is not sent.

  ## Examples

      iex> Diavasi.Decision.renew_at(1000, 2500)
      [500, 1000, 1500, 2000]
      iex> Diavasi.Decision.renew_at(0, 2500)
      []
  """
  @spec renew_at(non_neg_integer(), non_neg_integer()) :: [non_neg_integer()]
  def renew_at(lease_ms, _work_ms) when lease_ms <= 0, do: []
  def renew_at(_lease_ms, work_ms) when work_ms <= 0, do: []

  def renew_at(lease_ms, work_ms) do
    half = div(lease_ms, 2)
    if half == 0, do: [], else: collect_renew_at(half, half, work_ms, [])
  end

  defp collect_renew_at(at, _half, work_ms, acc) when at >= work_ms, do: Enum.reverse(acc)

  defp collect_renew_at(at, half, work_ms, acc) do
    collect_renew_at(at + half, half, work_ms, [at | acc])
  end
end
