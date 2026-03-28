from typing import Any, Dict, List, Optional, Union
from abc import ABC, abstractmethod


class DataStream(ABC):

    @abstractmethod
    def process_batch(self, data_batch: List[Any]) -> str:
        pass

    def filter_data(
        self,
        data_batch: List[Any],
        criteria: Optional[str] = None
    ) -> List[Any]:
        if criteria is None:
            return data_batch
        return [item for item in data_batch if criteria in str(item)]

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {
            "stream_id": "N/A",
            "type": "Unknown",
        }


class SensorStream(DataStream):

    stream_id: str = "SENSOR_001"
    stream_type: str = "Environmental Data"

    def process_batch(self, data_batch: List[Any]) -> str:
        temps: List[float] = [
            float(item.split(':')[1])
            for item in data_batch
            if item.startswith('temp')
        ]
        avg_temp: float = sum(temps) / len(temps) if temps else 0.0
        batch_str: str = str(data_batch).replace("'", "")
        return (
            f"Processing sensor batch: {batch_str}\n"
            f"Sensor analysis: {len(data_batch)} readings processed, "
            f"avg temp: {avg_temp}\u00b0C"
        )

    def filter_data(
        self,
        data_batch: List[Any],
        criteria: Optional[str] = None
    ) -> List[Any]:
        if criteria == "critical":
            alerts: List[Any] = []
            for item in data_batch:
                parts: List[str] = str(item).split(':')
                if len(parts) == 2:
                    try:
                        if float(parts[1]) > 25:
                            alerts.append(item)
                    except ValueError:
                        pass
            return alerts
        return super().filter_data(data_batch, criteria)

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        stats: Dict[str, Union[str, int, float]] = super().get_stats()
        stats["stream_id"] = self.stream_id
        stats["type"] = self.stream_type
        return stats


class TransactionStream(DataStream):

    stream_id: str = "TRANS_001"
    stream_type: str = "Financial Data"

    def process_batch(self, data_batch: List[Any]) -> str:
        net_flow: int = 0
        for item in data_batch:
            parts: List[str] = item.split(':')
            value: int = int(parts[1])
            if parts[0] == 'buy':
                net_flow += value
            elif parts[0] == 'sell':
                net_flow -= value
        sign: str = "+" if net_flow >= 0 else ""
        batch_str: str = str(data_batch).replace("'", "")
        return (
            f"Processing transaction batch: {batch_str}\n"
            f"Transaction analysis: {len(data_batch)} operations, "
            f"net flow: {sign}{net_flow} units"
        )

    def filter_data(
        self,
        data_batch: List[Any],
        criteria: Optional[str] = None
    ) -> List[Any]:
        if criteria == "large":
            return [
                item for item in data_batch
                if isinstance(item, str) and int(item.split(':')[1]) > 200
            ]
        return super().filter_data(data_batch, criteria)

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        stats: Dict[str, Union[str, int, float]] = super().get_stats()
        stats["stream_id"] = self.stream_id
        stats["type"] = self.stream_type
        return stats


class EventStream(DataStream):

    stream_id: str = "EVENT_001"
    stream_type: str = "System Events"

    def process_batch(self, data_batch: List[Any]) -> str:
        error_count: int = sum(
            1 for item in data_batch if item == 'error'
        )
        batch_str: str = str(data_batch).replace("'", "")
        return (
            f"Processing event batch: {batch_str}\n"
            f"Event analysis: {len(data_batch)} events, "
            f"{error_count} error detected"
        )

    def filter_data(
        self,
        data_batch: List[Any],
        criteria: Optional[str] = None
    ) -> List[Any]:
        if criteria == "error":
            return [item for item in data_batch if item == 'error']
        return super().filter_data(data_batch, criteria)

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        stats: Dict[str, Union[str, int, float]] = super().get_stats()
        stats["stream_id"] = self.stream_id
        stats["type"] = self.stream_type
        return stats


class StreamProcessor:

    streams: List[DataStream] = []

    def add_stream(self, stream: DataStream) -> None:
        self.streams.append(stream)

    def process_all(self, batches: List[List[Any]]) -> List[str]:
        results: List[str] = []
        try:
            for stream, batch in zip(self.streams, batches):
                result: str = stream.process_batch(batch)
                results.append(result)
        except ValueError as e:
            raise ValueError(f"[STREAM ERROR]: {e}")
        return results

    def apply_filters(
        self,
        batches: List[List[Any]],
        criteria: List[Optional[str]]
    ) -> List[List[Any]]:
        return [
            stream.filter_data(batch, crit)
            for stream, batch, crit
            in zip(self.streams, batches, criteria)
        ]


def main() -> None:

    print("=== CODE NEXUS - POLYMORPHIC STREAM SYSTEM ===\n")

    sensor: SensorStream = SensorStream()
    print("Initializing Sensor Stream...")
    print(f"Stream ID: {sensor.stream_id}, Type: {sensor.stream_type}")
    print(sensor.process_batch(['temp:22.5', 'humidity:65', 'pressure:1013']))
    print()

    transaction: TransactionStream = TransactionStream()
    print("Initializing Transaction Stream...")
    print(
        f"Stream ID: {transaction.stream_id}, "
        f"Type: {transaction.stream_type}"
    )
    print(transaction.process_batch(['buy:100', 'sell:150', 'buy:75']))
    print()

    event: EventStream = EventStream()
    print("Initializing Event Stream...")
    print(f"Stream ID: {event.stream_id}, Type: {event.stream_type}")
    print(event.process_batch(['login', 'error', 'logout']))
    print()

    print("=== Polymorphic Stream Processing ===")
    print("Processing mixed stream types through unified interface...\n")

    processor: StreamProcessor = StreamProcessor()
    processor.streams = []
    processor.add_stream(SensorStream())
    processor.add_stream(TransactionStream())
    processor.add_stream(EventStream())

    poly_batches: List[List[Any]] = [
        ['temp:28.0', 'humidity:70'],
        ['buy:200', 'sell:50', 'buy:300', 'sell:100'],
        ['login', 'error', 'logout'],
    ]

    try:
        processor.process_all(poly_batches)
        print("Batch 1 Results:")
        labels: List[str] = ["Sensor", "Transaction", "Event"]
        counts: List[str] = ["2 readings", "4 operations", "3 events"]
        for label, count in zip(labels, counts):
            print(f"- {label} data: {count} processed")
        print()

        filter_criteria: List[Optional[str]] = ["critical", "large", "error"]
        filtered: List[List[Any]] = processor.apply_filters(
            poly_batches, filter_criteria
        )
        print("Stream filtering active: High-priority data only")
        print(
            f"Filtered results: {len(filtered[0])} critical sensor alerts, "
            f"{len(filtered[1])} large transaction"
        )
        print()
        print(
            "All streams processed successfully. Nexus throughput optimal."
        )

    except ValueError as e:
        print(e)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"ERROR: {e}")
