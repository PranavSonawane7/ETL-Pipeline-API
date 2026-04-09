"""
Data Transformers for ETL Pipeline
===================================
Transform and process data with various operations
"""
import re
import logging
from abc import ABC, abstractmethod
from typing import Dict, Any, List, Callable, Optional
from datetime import datetime
from functools import reduce

logger = logging.getLogger(__name__)


class BaseTransformer(ABC):
    """Base class for all data transformers"""
    
    def __init__(self, config: Dict[str, Any] = None):
        self.config = config or {}
    
    @abstractmethod
    def transform(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Transform a single record. Return None to filter out."""
        pass


class CleaningTransformer(BaseTransformer):
    """Clean and normalize data"""
    
    def transform(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        result = record.copy()
        
        strip_whitespace = self.config.get("strip_whitespace", True)
        lowercase_fields = self.config.get("lowercase_fields", [])
        uppercase_fields = self.config.get("uppercase_fields", [])
        remove_nulls = self.config.get("remove_nulls", False)
        default_values = self.config.get("default_values", {})
        
        for key, value in result.items():
            if isinstance(value, str):
                if strip_whitespace:
                    value = value.strip()
                if key in lowercase_fields:
                    value = value.lower()
                if key in uppercase_fields:
                    value = value.upper()
                result[key] = value
        
        for field, default in default_values.items():
            if field not in result or result[field] is None or result[field] == "":
                result[field] = default
        
        if remove_nulls:
            result = {k: v for k, v in result.items() if v is not None}
        
        return result


class MappingTransformer(BaseTransformer):
    """Rename and restructure fields"""
    
    def transform(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        field_mapping = self.config.get("field_mapping", {})
        keep_unmapped = self.config.get("keep_unmapped", True)
        computed_fields = self.config.get("computed_fields", {})
        
        if field_mapping:
            if keep_unmapped:
                result = record.copy()
                for old_name, new_name in field_mapping.items():
                    if old_name in result:
                        result[new_name] = result.pop(old_name)
            else:
                result = {}
                for old_name, new_name in field_mapping.items():
                    if old_name in record:
                        result[new_name] = record[old_name]
        else:
            result = record.copy()
        
        for field_name, expression in computed_fields.items():
            try:
                result[field_name] = self._evaluate_expression(expression, result)
            except Exception as e:
                logger.warning(f"Failed to compute field {field_name}: {e}")
                result[field_name] = None
        
        return result
    
    def _evaluate_expression(self, expression: str, record: Dict[str, Any]) -> Any:
        """Safely evaluate simple expressions"""
        if expression.startswith("concat:"):
            fields = expression[7:].split(",")
            return " ".join(str(record.get(f.strip(), "")) for f in fields)
        
        if expression.startswith("format:"):
            template = expression[7:]
            return template.format(**record)
        
        if expression == "now":
            return datetime.utcnow().isoformat()
        
        if expression.startswith("field:"):
            return record.get(expression[6:])
        
        return expression


class FilterTransformer(BaseTransformer):
    """Filter records based on conditions"""
    
    def transform(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        conditions = self.config.get("conditions", [])
        match_all = self.config.get("match_all", True)
        
        if not conditions:
            return record
        
        results = []
        for condition in conditions:
            field = condition.get("field")
            operator = condition.get("operator", "eq")
            value = condition.get("value")
            
            field_value = record.get(field)
            match = self._evaluate_condition(field_value, operator, value)
            results.append(match)
        
        if match_all:
            return record if all(results) else None
        else:
            return record if any(results) else None
    
    def _evaluate_condition(self, field_value: Any, operator: str, value: Any) -> bool:
        """Evaluate a single condition"""
        if operator == "eq":
            return field_value == value
        elif operator == "ne":
            return field_value != value
        elif operator == "gt":
            return field_value > value
        elif operator == "gte":
            return field_value >= value
        elif operator == "lt":
            return field_value < value
        elif operator == "lte":
            return field_value <= value
        elif operator == "contains":
            return value in str(field_value) if field_value else False
        elif operator == "startswith":
            return str(field_value).startswith(value) if field_value else False
        elif operator == "endswith":
            return str(field_value).endswith(value) if field_value else False
        elif operator == "regex":
            return bool(re.match(value, str(field_value))) if field_value else False
        elif operator == "in":
            return field_value in value
        elif operator == "not_in":
            return field_value not in value
        elif operator == "is_null":
            return field_value is None
        elif operator == "is_not_null":
            return field_value is not None
        elif operator == "is_empty":
            return field_value is None or field_value == "" or field_value == []
        elif operator == "is_not_empty":
            return field_value is not None and field_value != "" and field_value != []
        else:
            logger.warning(f"Unknown operator: {operator}")
            return True


class AggregationTransformer(BaseTransformer):
    """Aggregate data (note: requires batch processing)"""
    
    def __init__(self, config: Dict[str, Any] = None):
        super().__init__(config)
        self._buffer: List[Dict[str, Any]] = []
        self._grouped_data: Dict[str, List[Dict[str, Any]]] = {}
    
    def transform(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        group_by = self.config.get("group_by", [])
        
        if group_by:
            key = tuple(record.get(field) for field in group_by)
            key_str = str(key)
            if key_str not in self._grouped_data:
                self._grouped_data[key_str] = []
            self._grouped_data[key_str].append(record)
        else:
            self._buffer.append(record)
        
        return None
    
    def finalize(self) -> List[Dict[str, Any]]:
        """Call after all records processed to get aggregated results"""
        aggregations = self.config.get("aggregations", {})
        group_by = self.config.get("group_by", [])
        results = []
        
        data_groups = self._grouped_data if group_by else {"all": self._buffer}
        
        for group_key, records in data_groups.items():
            if not records:
                continue
            
            result = {}
            
            if group_by and group_key != "all":
                key_values = eval(group_key)
                for i, field in enumerate(group_by):
                    result[field] = key_values[i]
            
            for output_field, agg_config in aggregations.items():
                source_field = agg_config.get("field")
                agg_type = agg_config.get("type", "count")
                
                values = [r.get(source_field) for r in records if r.get(source_field) is not None]
                
                if agg_type == "count":
                    result[output_field] = len(records)
                elif agg_type == "sum":
                    result[output_field] = sum(float(v) for v in values)
                elif agg_type == "avg":
                    result[output_field] = sum(float(v) for v in values) / len(values) if values else 0
                elif agg_type == "min":
                    result[output_field] = min(values) if values else None
                elif agg_type == "max":
                    result[output_field] = max(values) if values else None
                elif agg_type == "first":
                    result[output_field] = values[0] if values else None
                elif agg_type == "last":
                    result[output_field] = values[-1] if values else None
                elif agg_type == "list":
                    result[output_field] = values
            
            results.append(result)
        
        return results


class TypeCastTransformer(BaseTransformer):
    """Convert field types"""
    
    def transform(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        result = record.copy()
        type_mapping = self.config.get("type_mapping", {})
        
        for field, target_type in type_mapping.items():
            if field in result and result[field] is not None:
                try:
                    result[field] = self._cast_value(result[field], target_type)
                except (ValueError, TypeError) as e:
                    logger.warning(f"Failed to cast {field} to {target_type}: {e}")
        
        return result
    
    def _cast_value(self, value: Any, target_type: str) -> Any:
        if target_type == "string":
            return str(value)
        elif target_type == "int":
            return int(float(value))
        elif target_type == "float":
            return float(value)
        elif target_type == "bool":
            if isinstance(value, str):
                return value.lower() in ("true", "1", "yes", "on")
            return bool(value)
        elif target_type == "datetime":
            if isinstance(value, str):
                return datetime.fromisoformat(value.replace("Z", "+00:00"))
            return value
        elif target_type == "date":
            if isinstance(value, str):
                return datetime.fromisoformat(value.split("T")[0]).date()
            return value
        else:
            return value


class TransformationPipeline:
    """Chain multiple transformers together"""
    
    def __init__(self, transformers: List[BaseTransformer] = None):
        self.transformers = transformers or []
        self._aggregators: List[AggregationTransformer] = []
        
        for t in self.transformers:
            if isinstance(t, AggregationTransformer):
                self._aggregators.append(t)
    
    def add_transformer(self, transformer: BaseTransformer) -> "TransformationPipeline":
        self.transformers.append(transformer)
        if isinstance(transformer, AggregationTransformer):
            self._aggregators.append(transformer)
        return self
    
    def transform(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Apply all transformers to a record"""
        result = record
        for transformer in self.transformers:
            if result is None:
                return None
            result = transformer.transform(result)
        return result
    
    def finalize(self) -> List[Dict[str, Any]]:
        """Finalize aggregation transformers"""
        all_results = []
        for aggregator in self._aggregators:
            all_results.extend(aggregator.finalize())
        return all_results


def create_transformer(transformer_type: str, config: Dict[str, Any]) -> BaseTransformer:
    """Factory function to create transformers"""
    transformers = {
        "cleaning": CleaningTransformer,
        "mapping": MappingTransformer,
        "filter": FilterTransformer,
        "aggregation": AggregationTransformer,
        "typecast": TypeCastTransformer,
    }
    
    if transformer_type not in transformers:
        raise ValueError(f"Unknown transformer type: {transformer_type}")
    
    return transformers[transformer_type](config)
