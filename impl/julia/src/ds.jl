# DS on canonical gold (SEMANTICS.md section 4).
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

function sig(z)
    z >= 0 && return 1.0 / (1.0 + exp(-z))
    e = exp(z)
    return e / (1.0 + e)
end

function write_sync(p, bytes)
    return open(p, "w") do f
        write(f, bytes)
        sync_file(f)
    end
end

function read_features(lake)
    return with_dataset(joinpath(lake, "gold/pr_features.parquet")) do ds
        counts = map(name -> column(ds, name, Float64), PR_COUNTS)
        (;
            ids = column(ds, "id", Int64),
            merged = column(ds, "merged", Float64),
            counts = hcat(counts...),
            hours = column(ds, "hours_open", Float64),
            hour = column(ds, "hour", Float64),
            events = column(ds, "repo_events", Float64),
            member = column(ds, "is_member", Float64),
            draft = column(ds, "draft", Float64),
        )
    end
end

function read_activity(lake)
    return with_dataset(joinpath(lake, "gold/repo_activity.parquet")) do ds
        names = column(ds, "repo_name", RepoName)
        selected = findall(>=(20), column(ds, "total", Int64))
        counts = map(("push", "pr", "issues", "comment", "watch", "fork")) do name
            column(ds, name, Float64)[selected]
        end
        (; names = names[selected], counts = hcat(counts...))
    end
end

function read_rates(lake)
    return with_dataset(joinpath(lake, "gold/minute_rates.parquet")) do ds
        (; minutes = tsval.(column(ds, "minute", DateTime)), events = column(ds, "events", Float64))
    end
end

function describe_column(x)
    q25, q50, q75 = quantile(x, (0.25, 0.5, 0.75))
    return (; mean = mean(x), std = std(x), q25, q50, q75)
end

correlations(x, y) = (pearson = cor(x, y), spearman = cor(avg_ranks(x), avg_ranks(y)))

function describe_pr(pr)
    additions, deletions, files, commits, comments = eachcol(pr.counts)
    desc = Dict(PR_COUNTS[i] => describe_column(view(pr.counts, :, i)) for i in 1:5)
    desc["hours_open"] = describe_column(pr.hours)
    corr = (
        log_size__hours_open = correlations(log1p.(additions .+ deletions), pr.hours),
        commits__changed_files = correlations(commits, files),
        comments__hours_open = correlations(comments, pr.hours),
    )
    return desc, corr
end

const LOG_COUNTS = ["log1p_" * name for name in PR_COUNTS]

function ols(x, y)
    design = hcat(ones(length(y)), x)
    factor = qr(design)
    rd = abs.(diag(factor.R))
    if size(design, 1) < size(design, 2) || minimum(rd) <= 1.0e-10 * maximum(rd)
        error("OLS design is rank deficient (SEMANTICS 4)")
    end
    beta = factor \ y
    coef = Dict(zip(["intercept"; LOG_COUNTS], beta))
    r2 = 1 - sum(abs2, y - design * beta) / sum(abs2, y .- mean(y))
    return (; coef, r2)
end

function standardize!(x, fit = axes(x, 1))
    for c in eachcol(x)
        sample = view(c, fit)
        m = mean(sample)
        s = std(sample; corrected = false, mean = m)
        c .= (c .- m) ./ (iszero(s) ? 1.0 : s)
    end
    return x
end

function newton(x, y)
    w = zeros(size(x, 2))
    for it in 1:100
        p = sig.(x * w)
        gradient = x' * (p - y) / length(y)
        maximum(abs, gradient) < 1.0e-13 && return w, it
        weights = p .* (1 .- p)
        hessian = x' * (weights .* x) / length(y)
        w .-= cholesky(Symmetric(hessian)) \ gradient
    end
    error("logistic regression did not converge")
end

function logit(pr, counts)
    angle = 2pi .* pr.hour ./ 24
    x = hcat(counts, log1p.(pr.events), pr.member, pr.draft, sin.(angle), cos.(angle))
    test = iszero.(pr.ids .% 5)
    train = .!test
    standardize!(x, train)
    design = hcat(ones(length(test)), x)
    w, iters = newton(design[train, :], pr.merged[train])
    p = sig.(design[test, :] * w)
    y = pr.merged[test]
    positives = y .== 1
    n1 = count(positives)
    rate = mean(y)
    auc = (sum(avg_ranks(p)[positives]) - n1 * (n1 + 1) / 2) / (n1 * (length(y) - n1))
    names = ["intercept"; LOG_COUNTS; "log1p_repo_events"; "is_member"; "draft"; "hour_sin"; "hour_cos"]
    return (;
        coef_std = Dict(zip(names, w)), iters, n_train = count(train), n_test = length(y),
        test_auc = auc, test_accuracy = mean((p .>= 0.5) .== positives),
        test_majority_baseline = max(rate, 1 - rate), test_merged_rate = rate,
    )
end

# Observations and centers are columns so the distance loop reads contiguous values.
function assign!(labels, x, centers)
    inertia = 0.0
    for i in axes(x, 2)
        best = Inf
        for c in axes(centers, 2)
            distance = 0.0
            for j in axes(x, 1)
                distance += (x[j, i] - centers[j, c])^2
            end
            if distance < best
                best = distance
                labels[i] = c
            end
        end
        inertia += best
    end
    return inertia
end

function lloyd(x, centers)
    labels = zeros(Int, size(x, 2))
    prev = similar(labels)
    sums = similar(centers)
    sizes = zeros(Int, size(centers, 2))
    iters = 50
    for it in 1:50
        copyto!(prev, labels)
        assign!(labels, x, centers)
        labels == prev && (iters = min(iters, it - 1))
        fill!(sums, 0)
        fill!(sizes, 0)
        for i in eachindex(labels)
            c = labels[i]
            sizes[c] += 1
            for j in axes(x, 1)
                sums[j, c] += x[j, i]
            end
        end
        for c in eachindex(sizes)
            sizes[c] == 0 && continue
            for j in axes(x, 1)
                centers[j, c] = sums[j, c] / sizes[c]
            end
        end
    end
    inertia = assign!(labels, x, centers)
    order = sortperm(centers[1, :])
    labels = invperm(order)[labels] .- 1
    fill!(sizes, 0)
    for label in labels
        sizes[label + 1] += 1
    end
    centers_std = [centers[:, c] for c in order]
    return (; n_repos = length(labels), centers_std, sizes, inertia, iters), labels
end

function kmeans(activity, init, out)
    x = permutedims(standardize!(log1p.(activity.counts)))
    centers = stack(parse.(Float64, split(line, ',')) for line in eachline(init) if !isempty(strip(line)))
    result, labels = lloyd(x, centers)
    csv = IOBuffer()
    write(csv, "repo_name,cluster\n")
    for (name, label) in zip(activity.names, labels)
        nm = coalesce(name, "")
        if occursin(',', nm) || occursin('"', nm) || occursin('\n', nm)
            write(csv, "\"" * replace(nm, "\"" => "\"\"") * "\"")
        else
            write(csv, nm)
        end
        println(csv, ",", label)
    end
    mkpath(out)
    write_sync(joinpath(out, "kmeans_labels.csv"), take!(csv))
    return result
end

function anomalies(rates)
    med = median(rates.events)
    mad = median(abs.(rates.events .- med))
    iszero(mad) && error("MAD = 0: anomaly z undefined (SEMANTICS 4)")
    z = (rates.events .- med) ./ (1.4826 * mad)
    flagged = [
        (minute = fmt_us(rates.minutes[i]), events = rates.events[i], z = z[i])
            for i in eachindex(z) if abs(z[i]) > 3.5
    ]
    return (; minutes = length(z), median = med, mad, n_flagged = length(flagged), flagged)
end

function run_ds(lake::String, out::String, init::String)
    t0 = time()
    BLAS.set_num_threads(1)
    pr = read_features(lake)
    activity = read_activity(lake)
    rates = read_rates(lake)
    t1 = time()
    desc, corr = describe_pr(pr)
    t2 = time()
    counts = log1p.(pr.counts)
    regression = ols(counts, log1p.(pr.hours))
    t3 = time()
    classifier = logit(pr, counts)
    t4 = time()
    clusters = kmeans(activity, init, out)
    t5 = time()
    anomaly = anomalies(rates)
    t6 = time()
    stages = (read_s = t1 - t0, desc_corr_s = t2 - t1, ols_s = t3 - t2, logit_s = t4 - t3, kmeans_s = t5 - t4, anomaly_s = t6 - t5)
    total_s = t6 - t0
    res = (; lang = "julia", n_pr = length(pr.ids), desc, corr, ols = regression, logit = classifier, kmeans = clusters, anomaly, stages, total_s)
    write_sync(joinpath(out, "ds.json"), JSON.json(res, 2))
    fsync_path(out)
    return (; stage = "ds", ok = true, total_s, stages, stage_times = (ds_s = total_s,))
end
