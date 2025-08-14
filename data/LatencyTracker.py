import time
import statistics

class LatencyTracker:
    def __init__(self):
        self.times = []

    def record(self, func, *args, **kwargs):
        start = time.time()
        result = func(*args, **kwargs)
        duration = time.time() - start
        self.times.append(duration)
        return result

    def summary(self):
        if not self.times:
            return {
                "count": 0, 
                "avg": 0, 
                "min": 0,
                "max": 0,
                "median": 0,
                "p95": 0,
                "p99": 0,
                "std_dev": 0
            }
        
        sorted_times = sorted(self.times)
        count = len(self.times)
        
        return {
            "count": count,
            "avg": statistics.mean(self.times),
            "min": min(self.times),
            "max": max(self.times),
            "median": statistics.median(self.times),
            "p95": sorted_times[int(count * 0.95)] if count > 0 else 0,
            "p99": sorted_times[int(count * 0.99)] if count > 0 else 0,
            "std_dev": statistics.stdev(self.times) if count > 1 else 0
        }
    
    def get_percentile(self, percentile):
        """Отримати конкретний percentile"""
        if not self.times:
            return 0
        sorted_times = sorted(self.times)
        index = int(len(sorted_times) * percentile)
        return sorted_times[index] if index < len(sorted_times) else sorted_times[-1]
    
    def reset(self):
        """Очистити всі виміри"""
        self.times.clear()
    
    def merge(self, other_tracker):
        """Об'єднати з іншим трекером"""
        self.times.extend(other_tracker.times)
    
    def __str__(self):
        summary = self.summary()
        return (f"LatencyTracker(count={summary['count']}, "
                f"avg={summary['avg']*1000:.2f}ms, "
                f"p95={summary['p95']*1000:.2f}ms, "
                f"p99={summary['p99']*1000:.2f}ms)")
