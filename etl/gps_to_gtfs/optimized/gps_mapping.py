from math import sqrt, exp, pi
from utils import *

# =====================================================================

error_radius = 20

def spatial_probability(start_point, end_point, tr, sigma=1, error_radius=error_radius):
    """
    Calculate the spatial probability of a trajectory point being on a path segment.

    Args:
        start_point (list): Starting point of the path segment [lat, lng].
        end_point (list): Ending point of the path segment [lat, lng].
        tr (list): Trajectory point [lat, lng].
        sigma (float): Standard deviation for the Gaussian distribution.
        error_radius (float): Maximum allowable distance from the path segment.

    Returns:
        tuple: Vertical projection coordinates (lat, lng) and spatial probability (G_1),
               or 0 if the trajectory point is outside the error radius.
    """
    # Project the trajectory point onto the path segment
    vertical_projection_lat, vertical_projection_lng = project_gps_point(
        start_point[0], start_point[1], end_point[0], end_point[1], tr[0], tr[1]
    )

    # Calculate the perpendicular distance from the trajectory point to the path segment
    disp_0 = haversine_distance(tr[0], tr[1], vertical_projection_lat, vertical_projection_lng)
    if disp_0 > error_radius:
        return 0  # Return 0 if the trajectory point is outside the error radius

    # Calculate distances between points on the path segment
    s2e = haversine_distance(start_point[0], start_point[1], end_point[0], end_point[1])
    s2v = haversine_distance(start_point[0], start_point[1], vertical_projection_lat, vertical_projection_lng)
    v2e = haversine_distance(vertical_projection_lat, vertical_projection_lng, end_point[0], end_point[1])

    # Check if the trajectory point lies on the path segment
    if round(abs(s2e - s2v - v2e), 1) > 0.0:
        return 0  # Return 0 if the trajectory point does not lie on the path segment

    # Calculate distances from the trajectory point to the start, end, and projection points
    disp_1 = haversine_distance(tr[0], tr[1], start_point[0], start_point[1])
    disp_2 = haversine_distance(tr[0], tr[1], end_point[0], end_point[1])

    # Calculate the minimum distance to the path segment
    H = min(disp_1, disp_2, disp_0)

    # Compute the spatial probability using a Gaussian distribution
    G_1 = 1 / (sqrt(2 * pi) * sigma) * exp(- (H ** 2) / (2 * (sigma ** 2)))

    return vertical_projection_lat, vertical_projection_lng, G_1

def transmission_probability(raw_pre_tr, pre_tr, raw_tr, tr):
    """
    Calculate the transmission probability between consecutive trajectory points.

    Args:
        raw_pre_tr (list): Previous raw trajectory point [lat, lng].
        pre_tr (list): Previous mapped trajectory point [lat, lng].
        raw_tr (list): Current raw trajectory point [lat, lng].
        tr (list): Current mapped trajectory point [lat, lng].

    Returns:
        float: Transmission probability (G_2).
    """
    # Calculate distances between raw and mapped trajectory points
    raw_dist = haversine_distance(raw_pre_tr[0], raw_pre_tr[1], raw_tr[0], raw_tr[1])
    map_dist = haversine_distance(pre_tr[0], pre_tr[1], tr[0], tr[1])

    # Compute the transmission probability
    if raw_dist == 0 or map_dist == 0:
        G_2 = 0  # Return 0 if either distance is zero
    else:
        G_2 = raw_dist / map_dist

    return G_2

def comprehensive_probability(G_1, G_2):
    """
    Calculate the comprehensive probability based on spatial and transmission probabilities.

    Args:
        G_1 (float): Spatial probability.
        G_2 (float): Transmission probability.

    Returns:
        float: Comprehensive probability calculated as the square root of the product of G_1 and G_2.
    """
    # Calculate the comprehensive probability using the geometric mean
    G = sqrt(G_1 * G_2)
    return G

def bus_trajectory_mapping(paths, bus_trajectory, sigma=5, error_radius=error_radius):
    """
    Map bus trajectory points to the closest path segments based on spatial and transmission probabilities.

    Args:
        paths (pd.DataFrame): DataFrame containing path segments with latitude, longitude, and point IDs.
        bus_trajectory (pd.DataFrame): DataFrame containing bus trajectory points with latitude, longitude, and trajectory IDs.
        sigma (float): Standard deviation for the Gaussian distribution used in spatial probability calculation.
        error_radius (float): Maximum allowable distance from the path segment for mapping.

    Returns:
        pd.DataFrame: Updated bus_trajectory DataFrame with mapped point IDs, vertical projection coordinates, and probabilities.
    """
    num_points = len(paths) - 1  # Number of path segments

    # Iterate through each trajectory point
    for _, traj in bus_trajectory.iterrows():
        traj_geo = [traj['lat'], traj['lng']]  # Current trajectory point coordinates
        G = 0  # Initialize the highest comprehensive probability
        candidate_point_id = None  # Initialize the candidate point ID
        traj_ver_lat = None  # Initialize the vertical projection latitude
        traj_ver_lng = None  # Initialize the vertical projection longitude

        # Iterate through each path segment
        for inx in range(num_points):
            start_point = [paths.iloc[inx]['lat'], paths.iloc[inx]['lng']]  # Start point of the segment
            end_point = [paths.iloc[inx + 1]['lat'], paths.iloc[inx + 1]['lng']]  # End point of the segment

            # Calculate spatial probability for the trajectory point on the current segment
            result = spatial_probability(start_point=start_point, end_point=end_point, tr=traj_geo, sigma=sigma, error_radius=error_radius)
            if result != 0:
                ver_lat, ver_lng, G_1 = result  # Extract vertical projection and spatial probability
            else:
                ver_lat, ver_lng, G_1 = None, None, 0  # No valid spatial probability

            # Calculate transmission probability
            if traj['traj_id'] == 1:  # First trajectory point
                G_2 = 1  # No previous point, so transmission probability is 1
            elif G_1 == 0:  # No valid spatial probability
                G_2 = 0
            else:
                G_2 = transmission_probability(raw_pre_tr=raw_pre_traj, pre_tr=pre_traj, raw_tr=traj_geo, tr=[ver_lat, ver_lng])

            # Calculate comprehensive probability
            g = comprehensive_probability(G_1, G_2)
            if g > G:  # Update the best match if the current probability is higher
                G = g
                candidate_point_id = paths.iloc[inx]['point_id']  # Update candidate point ID
                traj_ver_lat = ver_lat  # Update vertical projection latitude
                traj_ver_lng = ver_lng  # Update vertical projection longitude

        # Update previous trajectory points for the next iteration
        if candidate_point_id is not None:
            raw_pre_traj = [traj['lat'], traj['lng']]  # Update raw previous trajectory point
            pre_traj = [traj_ver_lat, traj_ver_lng]  # Update mapped previous trajectory point
        elif (candidate_point_id is None) and (traj['traj_id'] == 1):
            # If no candidate point ID is found and it's the first trajectory point, set it to 0.
            # Fall back to the point's own raw coordinates for ver_lat/ver_lng instead of
            # leaving them None: a None here survives the caller's dropna(subset=["point_id"])
            # filter (since point_id is set to 0, not NaN) and poisons later haversine-based
            # interpolation for nearby stops with NaN, which then overflows the INT cast on
            # write. Using the raw point as its own projection is a reasonable approximation
            # for this single first-point edge case.
            candidate_point_id = 0
            traj_ver_lat = traj['lat']
            traj_ver_lng = traj['lng']
            raw_pre_traj = [traj['lat'], traj['lng']]
            pre_traj = [traj['lat'], traj['lng']]

        # Update the bus_trajectory DataFrame with the mapping results
        bus_trajectory.at[traj.name, 'point_id'] = candidate_point_id
        bus_trajectory.at[traj.name, 'ver_lat'] = traj_ver_lat
        bus_trajectory.at[traj.name, 'ver_lng'] = traj_ver_lng

    return bus_trajectory
