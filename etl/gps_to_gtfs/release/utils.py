import numpy as np
from math import radians, sin, cos, sqrt, atan2

def vectorized_haversine(lat1, lon1, lat2, lon2):
    """Vectorized calculation of the great-circle distance between points in meters."""
    # 1. Force all inputs to float to gracefully convert None to np.nan
    lat1 = np.asarray(lat1, dtype=float)
    lon1 = np.asarray(lon1, dtype=float)
    lat2 = np.asarray(lat2, dtype=float)
    lon2 = np.asarray(lon2, dtype=float)
    
    # 2. Perform the math safely
    lon1, lat1, lon2, lat2 = map(np.radians, [lon1, lat1, lon2, lat2])
    dlon = lon2 - lon1 
    dlat = lat2 - lat1 
    a = np.sin(dlat/2.0)**2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon/2.0)**2
    
    # Handle potential negative zeros due to float precision before sqrt
    a = np.clip(a, 0.0, 1.0) 
    
    c = 2 * np.arcsin(np.sqrt(a)) 
    r = 6371000 # Radius of earth in meters
    return c * r


def degrees_to_radians(lat_1, lng_1, lat_2, lng_2):
    """Convert four degree values to radians and return as a tuple of floats.

    This helper returns a concrete tuple (not a lazy map) for clearer semantics.
    """
    return tuple(map(radians, (lat_1, lng_1, lat_2, lng_2)))


def haversine_distance(lat_1, lng_1, lat_2, lng_2):
    """Scalar Haversine distance (meters) between two (lat,lon) points in degrees.

    Uses the same stable formulation as the vectorized version but with math
    functions for small-scale scalar calculations.
    """
    # Convert degrees to radians (explicit tuple unpacking)
    lat_1, lng_1, lat_2, lng_2 = degrees_to_radians(lat_1, lng_1, lat_2, lng_2)

    # Differences
    d_lat = lat_2 - lat_1
    d_lng = lng_2 - lng_1

    # Haversine formula
    a = sin(d_lat / 2.0) ** 2 + cos(lat_1) * cos(lat_2) * sin(d_lng / 2.0) ** 2
    c = 2 * atan2(sqrt(a), sqrt(1.0 - a))

    # Earth's radius in meters
    return 6_371_000.0 * c


def project_gps_point(x1, y1, x2, y2, x0, y0, clamp_to_segment=False):
    """Project point (x0, y0) orthogonally onto the line defined by (x1,y1)-(x2,y2).

    Args:
        x1, y1: coordinates of line start.
        x2, y2: coordinates of line end.
        x0, y0: point to project.
        clamp_to_segment: if True, clamps the projection to the segment endpoints.

    Returns:
        (x_proj, y_proj): the coordinates of the projected point.

    Notes:
        - Handles degenerate case where the line is actually a single point.
        - Works for plain floats; if you need vectorized behavior, call with numpy arrays.
    """
    # Step 1: vector from line start to end and from start to point
    dx = x2 - x1
    dy = y2 - y1

    # Degenerate case: line defined by a single point
    if dx == 0 and dy == 0:
        return x1, y1

    # Step 2: compute projection scalar t along the line (can be outside [0,1])
    t = ((x0 - x1) * dx + (y0 - y1) * dy) / (dx * dx + dy * dy)

    # Optionally clamp to segment
    if clamp_to_segment:
        if t < 0:
            t = 0.0
        elif t > 1:
            t = 1.0

    # Step 3: compute projected coordinates
    x_proj = x1 + t * dx
    y_proj = y1 + t * dy

    return x_proj, y_proj