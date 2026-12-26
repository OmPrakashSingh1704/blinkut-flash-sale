import threading


class Singleton(type):
    """Metaclass: the first call creates the instance, every later call returns it.

    Instances are kept per class, so each subclass gets its own single instance.
    """

    _instances: dict[type, object] = {}
    _lock = threading.RLock()  # re-entrant: one singleton may create another in __init__

    def __call__(cls, *args, **kwargs):
        if cls not in cls._instances:
            with cls._lock:
                if cls not in cls._instances:
                    cls._instances[cls] = super().__call__(*args, **kwargs)
        return cls._instances[cls]
