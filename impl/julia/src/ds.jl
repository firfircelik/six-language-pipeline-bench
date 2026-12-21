# DS stage on the frozen canonical gold (SEMANTICS.md section 4), hand-written float64.
mean_(v) = sum(v) / length(v)

function std_ddof(v, ddof)
    m = mean_(v)
    s = 0.0
    for x in v
        s += (x - m)^2
    end
    return sqrt(s / (length(v) - ddof))
end

function quantile_sorted(s, q)
    h = (length(s) - 1) * q
    lo = floor(Int, h)
    hi = min(lo + 1, length(s) - 1)
    t = h - lo
    a = s[lo + 1]
    b = s[hi + 1]
    return t >= 0.5 ? b - (b - a) * (1.0 - t) : a + (b - a) * t
end

function median_(v)
    s = sort(v)
    n = length(s)
    return isodd(n) ? s[n ÷ 2 + 1] : (s[n ÷ 2] + s[n ÷ 2 + 1]) / 2
end

function pearson(x, y)
    mx = mean_(x)
    my = mean_(y)
    sxy = 0.0
    sxx = 0.0
    syy = 0.0
    for i in eachindex(x)
        a = x[i] - mx
        b = y[i] - my
        sxy += a * b
        sxx += a * a
        syy += b * b
    end
    return sxy / sqrt(sxx * syy)
end

function avg_ranks(v)
    n = length(v)
    idx = sortperm(v)
    r = Vector{Float64}(undef, n)
    p = 1
    while p <= n
        j = p
        while j + 1 <= n && v[idx[j + 1]] == v[idx[p]]
            j += 1
        end
        avg = (p + j - 2) / 2 + 1   # 1-based average rank: ((p-1)+(j-1))/2 + 1
        for k in p:j
            r[idx[k]] = avg
        end
        p = j + 1
    end
    return r
end

function standardize!(cols, fit)
    for c in cols
        f = fit === nothing ? c : c[fit]
        m = mean_(f)
        s = std_ddof(f, 0.0)
        s == 0.0 && (s = 1.0)
        for i in eachindex(c)
            c[i] = (c[i] - m) / s
        end
    end
    return
end

log1p_(v) = [log1p(x) for x in v]

function qr_solve(a::Vector{Vector{Float64}}, y::Vector{Float64})
    p = length(a)
    n = length(y)
    A = [copy(c) for c in a]
    b = copy(y)
    rd = zeros(p)
    for k in 1:p
        nrm = 0.0
        for i in k:n
            nrm += A[k][i]^2
        end
        nrm = sqrt(nrm)
        alpha = A[k][k] > 0 ? -nrm : nrm
        v = [A[k][i] for i in k:n]
        v[1] -= alpha
        vv = sum(abs2, v)
        if vv > 0
            for j in k:p
                d = 0.0
                for i in k:n
                    d += v[i - k + 1] * A[j][i]
                end
                f = 2 * d / vv
                for i in k:n
                    A[j][i] -= f * v[i - k + 1]
                end
            end
            d = 0.0
            for i in k:n
                d += v[i - k + 1] * b[i]
            end
            f = 2 * d / vv
            for i in k:n
                b[i] -= f * v[i - k + 1]
            end
        end
        rd[k] = A[k][k]
    end
    rmax = maximum(abs, rd)
    for x in rd
        abs(x) <= 1.0e-10 * rmax && error("OLS design is rank deficient (SEMANTICS 4: fail, no pseudo-inverse)")
    end
    beta = zeros(p)
    for i in p:-1:1
        s = b[i]
        for j in (i + 1):p
            s -= A[j][i] * beta[j]
        end
        beta[i] = s / A[i][i]
    end
    return beta
end

function chol_solve(h::Matrix{Float64}, g::Vector{Float64})
    k = length(g)
    l = zeros(k, k)
    for i in 1:k, j in 1:i
        s = h[i, j]
        for m in 1:(j - 1)
            s -= l[i, m] * l[j, m]
        end
        if i == j
            s <= 0 && error("logit Hessian not positive definite (separation?)")
            l[i, i] = sqrt(s)
        else
            l[i, j] = s / l[j, j]
        end
    end
    z = zeros(k)
    for i in 1:k
        s = g[i]
        for m in 1:(i - 1)
            s -= l[i, m] * z[m]
        end
        z[i] = s / l[i, i]
    end
    d = zeros(k)
    for i in k:-1:1
        s = z[i]
        for m in (i + 1):k
            s -= l[m, i] * d[m]
        end
        d[i] = s / l[i, i]
    end
    return d
end

function sig(z)
    z >= 0 && return 1.0 / (1.0 + exp(-z))
    e = exp(z)
    return e / (1.0 + e)
end

num(v) = Float64[ismissing(x) ? NaN : Float64(x) for x in v]

function write_sync(p, bytes)
    return open(p, "w") do f
        write(f, bytes)
        flush(f)
        ccall(:fsync, Cint, (Cint,), fd(f))
    end
end

function run_ds(lake::String, out::String, init::String)
    t0 = time()
    t = t0
    st = Dict{String, Any}()
    res = Dict{String, Any}()
    c = read_cols(joinpath(lake, "gold/pr_features.parquet"), ["id", "merged", "additions", "deletions", "changed_files", "commits", "comments", "review_comments", "hours_open", "hour", "repo_events", "is_member", "draft"])
    ids = Int64[x for x in c["id"]]
    n = length(ids)
    F = Dict{String, Vector{Float64}}()
    F["merged"] = Float64[x === true ? 1.0 : 0.0 for x in c["merged"]]
    for k in ["additions", "deletions", "changed_files", "commits", "comments", "review_comments", "repo_events"]
        F[k] = num(c[k])
    end
    F["hours_open"] = num(c["hours_open"])
    F["hour"] = num(c["hour"])
    F["is_member"] = Float64[x === true ? 1.0 : 0.0 for x in c["is_member"]]
    F["draft"] = Float64[x === true ? 1.0 : 0.0 for x in c["draft"]]
    rc = read_cols(joinpath(lake, "gold/repo_activity.parquet"), ["repo_name", "push", "pr", "issues", "comment", "watch", "fork", "total"])
    ranames = rc["repo_name"]
    mc = read_cols(joinpath(lake, "gold/minute_rates.parquet"), ["minute", "events"])
    mins = Int64[tsval(x) for x in mc["minute"]]
    ev = num(mc["events"])
    st["read_s"] = time() - t
    res["lang"] = "julia"
    res["n_pr"] = n
    t = time()
    desc = Dict{String, Any}()
    for cname in ["additions", "deletions", "changed_files", "commits", "comments", "hours_open"]
        v = F[cname]
        s = sort(v)
        desc[cname] = Dict{String, Any}("mean" => mean_(v), "std" => std_ddof(v, 1.0), "q25" => quantile_sorted(s, 0.25), "q50" => quantile_sorted(s, 0.5), "q75" => quantile_sorted(s, 0.75))
    end
    res["desc"] = desc
    size_ = [log1p(F["additions"][i] + F["deletions"][i]) for i in 1:n]
    corr = Dict{String, Any}()
    for (k, x, y) in [("log_size__hours_open", size_, F["hours_open"]), ("commits__changed_files", F["commits"], F["changed_files"]), ("comments__hours_open", F["comments"], F["hours_open"])]
        corr[k] = Dict{String, Any}("pearson" => pearson(x, y), "spearman" => pearson(avg_ranks(x), avg_ranks(y)))
    end
    res["corr"] = corr
    st["desc_corr_s"] = time() - t
    t = time()
    feat = ["additions", "deletions", "changed_files", "commits", "comments", "review_comments"]
    xs = [log1p_(F[f]) for f in feat]
    yy = log1p_(F["hours_open"])
    p = length(feat) + 1
    design = Vector{Vector{Float64}}(undef, p)
    design[1] = ones(n)
    for j in 2:p
        design[j] = xs[j - 1]
    end
    beta = qr_solve(design, yy)
    my = mean_(yy)
    ssr = 0.0
    sst = 0.0
    for i in 1:n
        fit = beta[1]
        for j in 2:p
            fit += beta[j] * xs[j - 1][i]
        end
        ssr += (yy[i] - fit)^2
        sst += (yy[i] - my)^2
    end
    coef = Dict{String, Any}("intercept" => beta[1])
    for j in 1:length(feat)
        coef["log1p_" * feat[j]] = beta[j + 1]
    end
    res["ols"] = Dict{String, Any}("coef" => coef, "r2" => 1.0 - ssr / sst)
    st["ols_s"] = time() - t
    t = time()
    hour = F["hour"]
    l = Vector{Vector{Float64}}()
    for j in 1:length(feat)
        push!(l, copy(xs[j]))
    end
    push!(l, log1p_(F["repo_events"]))
    push!(l, copy(F["is_member"]))
    push!(l, copy(F["draft"]))
    push!(l, [sin(2pi * hour[i] / 24) for i in 1:n])
    push!(l, [cos(2pi * hour[i] / 24) for i in 1:n])
    names = vcat(["log1p_" * f for f in feat], ["log1p_repo_events", "is_member", "draft", "hour_sin", "hour_cos"])
    test = [ids[i] % 5 == 0 for i in 1:n]
    train = .!test
    standardize!(l, train)
    yv = F["merged"]
    k = length(l) + 1
    tr = findall(train)
    te = findall(test)
    w = zeros(k)
    iters = 0
    nt = length(tr)
    for it in 1:100
        g = zeros(k)
        h = zeros(k, k)
        row = zeros(k)
        for i in tr
            row[1] = 1.0
            for j in 2:k
                row[j] = l[j - 1][i]
            end
            z = 0.0
            for j in 1:k
                z += w[j] * row[j]
            end
            pi_ = sig(z)
            r_ = pi_ - yv[i]
            wi = pi_ * (1 - pi_)
            for a in 1:k
                xa = row[a]
                g[a] += r_ * xa
                for b in 1:a
                    h[a, b] += wi * xa * row[b]
                end
            end
        end
        for a in 1:k
            g[a] /= nt
            for b in 1:a
                h[a, b] /= nt
                h[b, a] = h[a, b]
            end
        end
        iters = it
        maximum(abs, g) < 1.0e-13 && break
        d = chol_solve(h, g)
        for a in 1:k
            w[a] -= d[a]
        end
    end
    pt = zeros(length(te))
    yt = zeros(length(te))
    for q in eachindex(te)
        i = te[q]
        z = w[1]
        for j in 2:k
            z += w[j] * l[j - 1][i]
        end
        pt[q] = sig(z)
        yt[q] = yv[i]
    end
    rk = avg_ranks(pt)
    n1 = 0.0
    rsum = 0.0
    for q in eachindex(yt)
        if yt[q] == 1.0
            n1 += 1
            rsum += rk[q]
        end
    end
    n0 = length(yt) - n1
    auc = (rsum - n1 * (n1 + 1) / 2) / (n1 * n0)
    acc = 0.0
    for q in eachindex(yt)
        (pt[q] >= 0.5) == (yt[q] == 1.0) && (acc += 1)
    end
    acc /= length(yt)
    rate = n1 / length(yt)
    cs = Dict{String, Any}("intercept" => w[1])
    for j in eachindex(names)
        cs[names[j]] = w[j + 1]
    end
    res["logit"] = Dict{String, Any}(
        "coef_std" => cs, "iters" => iters, "n_train" => length(tr), "n_test" => length(te), "test_auc" => auc,
        "test_accuracy" => acc, "test_majority_baseline" => max(rate, 1 - rate), "test_merged_rate" => rate
    )
    st["logit_s"] = time() - t
    t = time()
    kc = ["push", "pr", "issues", "comment", "watch", "fork"]
    tot = num(rc["total"])
    sel = [i for i in eachindex(tot) if tot[i] >= 20.0]
    m = length(sel)
    d = length(kc)
    kx = [Float64[log1p(rc[kc[j]][sel[q]]) for q in 1:m] for j in 1:d]
    standardize!(kx, nothing)
    cen = Vector{Float64}[]
    for ln in eachline(init)
        isempty(strip(ln)) && continue
        push!(cen, [parse(Float64, strip(x)) for x in split(ln, ",")])
    end
    kk = length(cen)
    lab = fill(-1, m)
    conv = 0
    assign_ = function ()
        inertia = 0.0
        for q in 1:m
            best = 1
            bd = Inf
            for cc in 1:kk
                s = 0.0
                for j in 1:d
                    x = kx[j][q] - cen[cc][j]
                    s += x * x
                end
                if s < bd
                    bd = s
                    best = cc
                end
            end
            lab[q] = best
            inertia += bd
        end
        return inertia
    end
    for it in 1:50
        prev = copy(lab)
        assign_()
        if lab == prev && conv == 0
            conv = it - 1
        end
        sm = zeros(kk, d)
        cnt = zeros(Int, kk)
        for q in 1:m
            cnt[lab[q]] += 1
            for j in 1:d
                sm[lab[q], j] += kx[j][q]
            end
        end
        for cc in 1:kk
            cnt[cc] > 0 && for j in 1:d
                cen[cc][j] = sm[cc, j] / cnt[cc]
            end
        end
    end
    inertia = assign_()
    conv == 0 && (conv = 50)
    order = sortperm([cen[c][1] for c in 1:kk])
    rank = zeros(Int, kk)
    for r in 1:kk
        rank[order[r]] = r - 1
    end
    sizes = zeros(Int64, kk)
    for q in 1:m
        sizes[rank[lab[q]] + 1] += 1
    end
    csv = IOBuffer()
    write(csv, "repo_name,cluster\n")
    for q in 1:m
        nm = ranames[sel[q]]
        nm = ismissing(nm) ? "" : nm
        if occursin(',', nm) || occursin('"', nm) || occursin('\n', nm)
            write(csv, "\"" * replace(nm, "\"" => "\"\"") * "\"")
        else
            write(csv, nm)
        end
        write(csv, "," * string(rank[lab[q]]) * "\n")
    end
    mkpath(out)
    write_sync(joinpath(out, "kmeans_labels.csv"), take!(csv))
    res["kmeans"] = Dict{String, Any}("n_repos" => m, "centers_std" => [cen[c] for c in order], "sizes" => sizes, "inertia" => inertia, "iters" => conv)
    st["kmeans_s"] = time() - t
    t = time()
    med = median_(ev)
    dev = abs.(ev .- med)
    mad = median_(dev)
    mad == 0.0 && error("MAD = 0: anomaly z undefined (SEMANTICS 4)")
    flagged = Any[]
    for i in eachindex(ev)
        z = (ev[i] - med) / (1.4826 * mad)
        abs(z) > 3.5 && push!(flagged, Dict{String, Any}("minute" => fmt_us(mins[i]), "events" => ev[i], "z" => z))
    end
    res["anomaly"] = Dict{String, Any}("minutes" => length(ev), "median" => med, "mad" => mad, "n_flagged" => length(flagged), "flagged" => flagged)
    st["anomaly_s"] = time() - t
    res["stages"] = st
    total = time() - t0
    res["total_s"] = total
    write_sync(joinpath(out, "ds.json"), JSON.json(res, 2))
    fsync_path(out)
    return Dict{String, Any}("stage" => "ds", "ok" => true, "total_s" => total, "stages" => st, "stage_times" => Dict("ds_s" => total))
end
