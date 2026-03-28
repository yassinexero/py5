from typing import Any, List, Dict, Union, Optional
from abc import ABC, abstractmethod


class DataProcessor(ABC):

    @abstractmethod
    def process(self, data: Any) -> str:
        pass

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    def format_output(self, result: Optional[str]) -> str:
        if result is None:
            return ""
        return result


class NumericProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        if isinstance(data, (int, float)):
            return data >= 0
        if isinstance(data, list):
            return all(
                isinstance(n, (int, float)) and n >= 0 for n in data
            )
        return False

    def process(self, data: Any) -> str:
        if isinstance(data, (int, float)):
            data = [data]
        if not data:
            raise SyntaxError(f"Invalid data to process {data}.")
        total: Union[int, float] = sum(data)
        avg: float = total / len(data)
        return (
            f"Processed {len(data)} numeric values, "
            f"sum={total}, avg={avg}"
        )

    def format_output(self, result: Optional[str]) -> str:
        return super().format_output(result)


class TextProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        return isinstance(data, str) and bool(data)

    def process(self, data: Any) -> str:
        if not data:
            raise SyntaxError(f"Invalid data to process {data}.")
        char_count: int = len(data)
        word_count: int = len(data.split())
        return f"Processed text: {char_count} characters, {word_count} words"

    def format_output(self, result: Optional[str]) -> str:
        return super().format_output(result)


class LogProcessor(DataProcessor):

    _valid_levels: List[str] = ['ERROR', 'INFO']

    def validate(self, data: Any) -> bool:
        if not isinstance(data, str):
            return False
        return any(level in data for level in self._valid_levels)

    def process(self, data: Any) -> str:
        if not data:
            raise SyntaxError(f"Invalid data to process {data}.")
        parts: List[str] = data.split(':', 1)
        message: str = parts[1].strip() if len(parts) > 1 else data
        if 'ERROR' in data:
            return f"[ALERT] ERROR level detected: {message}"
        return f"[INFO] INFO level detected: {message}"

    def format_output(self, result: Optional[str]) -> str:
        return super().format_output(result)


def run_processor(
    processor: DataProcessor,
    data: Any,
    label: str,
    val_msgs: Dict[str, Dict[bool, str]]
) -> Optional[str]:

    class_name: str = processor.__class__.__name__
    print(f"Initializing {label}...")
    if isinstance(data, str):
        print(f'Processing data: "{data}"')
    else:
        print(f"Processing data: {data}")

    is_valid: bool = processor.validate(data)
    print(f"Validation: {val_msgs[class_name][is_valid]}")

    result: Optional[str] = None
    if is_valid:
        result = processor.process(data)
    print(f"Output: {processor.format_output(result)}")
    print()
    return result


def process_multiple_data(
    entries: List[tuple]
) -> None:

    all_valid: bool = True
    result: Optional[str] = None

    try:
        for index, (processor, data) in enumerate(entries, 1):
            is_valid: bool = processor.validate(data)
            if is_valid:
                result = processor.process(data)
            else:
                all_valid = False
            print(f"Result {index}: {processor.format_output(result)}")
    except ValueError as e:
        raise ValueError(f"[PACK AND UNPACK ERROR]: {e}")

    status: str = (
        "Nexus ready for advanced streams."
        if all_valid
        else "Nexus not ready for advanced streams."
    )
    print(f"\nFoundation systems online. {status}")


def main() -> None:

    val_msgs: Dict[str, Dict[bool, str]] = {
        "NumericProcessor": {
            True: "Numeric data verified",
            False: "Numeric data not verified"
        },
        "TextProcessor": {
            True: "Text data verified",
            False: "Text data not verified"
        },
        "LogProcessor": {
            True: "Log entry verified",
            False: "Log entry not verified"
        }
    }

    single_runs: List[tuple] = [
        (NumericProcessor(), [1, 2, 3, 4, 5], "Numeric Processor"),
        (TextProcessor(), "Hello Nexus World", "Text Processor"),
        (LogProcessor(), "ERROR: Connection timeout", "Log Processor"),
    ]

    multi_runs: List[tuple] = [
        (NumericProcessor(), [1, 2, 3]),
        (TextProcessor(), "Hello  World"),
        (LogProcessor(), "INFO: System ready"),
    ]

    print("=== CODE NEXUS - DATA PROCESSOR FOUNDATION ===\n")

    try:
        for processor, data, label in single_runs:
            run_processor(processor, data, label, val_msgs)
    except ValueError as e:
        raise ValueError(f"[PACK AND UNPACK ERROR]: {e}")

    print("=== Polymorphic Processing Demo ===\n")
    process_multiple_data(multi_runs)


if __name__ == "__main__":
    try:
        main()
    except SyntaxError as e:
        print(f"[DATA ERROR]: {e}")
    except ValueError as e:
        print(e)
    except Exception as e:
        print(f"ERROR: {e}")
