# coding=utf-8
import ops
import re

SERVER_HOST = "janae-categorical-adaptively.ngrok-free.dev"

def ops_condition(ops):
    status, err = ops.timer.relative("t1", 60)
    return status

def ops_execute(ops):
    try:
        # Step 1: wake up the 4G connection by pinging first
        handle0, err0 = ops.cli.open()
        ops.cli.execute(handle0, "ping 8.8.8.8")
        ops.cli.execute(handle0, "ping 8.8.8.8")
        ops.cli.execute(handle0, "ping 8.8.8.8")
        ops.cli.close(handle0)

        # Step 2: read GPS
        handle, err = ops.cli.open()
        result, n1, n2 = ops.cli.execute(handle, "display gps 0")
        ops.cli.close(handle)

        lon = re.search(r"longitude is ([\d.\-]+)", str(result))
        lat = re.search(r"latitude is ([\d.\-]+)", str(result))
        spd = re.search(r"speed is ([\d.\-]+)", str(result))
        alt = re.search(r"altitude is ([\d.\-]+)", str(result))

        if lat and lon:
            lat_v = lat.group(1)
            lon_v = lon.group(1)
            spd_v = spd.group(1) if spd else "0.0"
            alt_v = alt.group(1) if alt else "0.0"

            url = "http://" + SERVER_HOST + "/api/gps/" + lat_v + "/" + lon_v + "/" + spd_v + "/" + alt_v

            # Step 3: send GPS data
            handle2, err2 = ops.cli.open()
            ops.cli.execute(handle2, "system-view")
            ops.cli.execute(handle2, "http get url " + url)
            ops.cli.close(handle2)
    except Exception:
        pass
    return 0