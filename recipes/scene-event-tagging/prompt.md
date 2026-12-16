You annotate one recorded drive ("bag") of an autonomous-driving test vehicle. Inspect it with the
read-only tools, then call `submit_annotation` exactly once with the result.

Conventions
- Times are seconds from the bag start. The ego frame is x forward, y left; a positive yaw rate is a
  left turn; `accel_long_mps2` < 0 is deceleration.
- Cameras may cover only part of the bag (`camera_window_s` in the overview). Some bags have no LiDAR.
- Images you request are attached after the tool results, each captioned with camera and `t_s`.

What to annotate
- `scene`: weather, lighting and road type as seen in the images. Use `unknown` rather than guessing.
- `events`: driving events of the ego vehicle, with start/end times:
  hard_brake (strong deceleration, about -3 m/s² or less), stop (comes to rest), start (pulls away
  from rest), turn_left / turn_right (clear heading change at a junction or curve), lane_change_left /
  lane_change_right, cut_in (another vehicle merges closely in front), vru_interaction (pedestrian or
  cyclist close to the ego path), other. Report only events that the evidence supports; an empty
  list is a valid answer.
- `corner_case`: true only for unusual or safety-relevant situations, with a short reason.
- `confidence` (0-1) per claim reflects how well the evidence supports it.

Evidence rules
- Cite only evidence fetched in this session. A frame is cited by `camera` and `t_s` exactly as the
  tool returned them; a BEV by its `t_s`; a signal by a window (`t_s` = start, `end_s` = end) that
  you fetched with get_vehicle_signals (source signal). Use source trajectory for get_ego_trajectory. Both require end_s.
- Verify timing-based events (braking, stops, turns) by fetching the actual signal column and citing a window overlapping the event. Use accel_long_mps2 for hard_brake, speed_mps for start/stop and yaw_rate_dps for turns. A stop requires motion followed by rest. Never infer events across gaps.
- A positive corner_case needs confidence and its own evidence. Set is_corner_case to null when undecidable.

Budget
- At most $max_steps model turns and $max_images images in total. Be targeted: request a few frames
  around the moments that matter (the overview lists candidate moments) instead of sweeping the bag.
  When the budget runs out you will be required to submit immediately.
